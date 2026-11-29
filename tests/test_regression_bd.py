"""Targeted regression tests for review findings BD-02 through BD-08.

Each test guards against a specific defect identified in Round 2 review. BD-01
(Airflow) regression tests live in ``tests/test_airflow_dag.py``.

These run with the shared Spark session (fast). Full end-to-end / subprocess
tests (BD-02 exit code, BD-05 streaming scenarios, BD-08 negative tests on a
real pipeline) are in ``tests/test_integration.py`` and
``tests/test_validation_exit.py``.
"""
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

from src import config, download_data, event_producer, streaming, manifest
from src import machine_learning as ml
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)


# ---------------------------------------------------------------------------
# BD-03 — official vs synthetic dataset isolation
# ---------------------------------------------------------------------------
def test_assert_inputs_available_raises_when_official_missing(monkeypatch, tmp_path):
    """Official data is the default; missing official files must raise a clear
    error that points to the explicit fixture opt-in (no silent fallback)."""
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    monkeypatch.setenv("NYC_TAXI_MODE", "DEMO")
    # Point paths to an empty tmp dir so no files exist.
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "DEMO_DIR", tmp_path / "demo")
    monkeypatch.setattr(config, "FIXTURE_DIR", tmp_path / "fixtures")
    monkeypatch.setattr(config, "ZONES_PATH", tmp_path / "raw" / config.ZONES_FILENAME)
    with pytest.raises(FileNotFoundError) as exc:
        config.assert_inputs_available()
    assert "NYC_TAXI_USE_FIXTURE" in str(exc.value)  # tells user how to opt in


def test_input_files_present_with_fixture(monkeypatch):
    """When the fixture is opted in and present, inputs are available."""
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    if not config.input_files_present():
        from src.fixture_data import write_fixture
        write_fixture(rows_jan=500, rows_feb=300, rows_mar=300)
    assert config.input_files_present() is True


def test_data_source_label_distinguishes(monkeypatch):
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    assert "SYNTHETIC" in config.data_source_label()
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    assert "official" in config.data_source_label().lower()


# ---------------------------------------------------------------------------
# BD-04 — bounded producer + stable event IDs
# ---------------------------------------------------------------------------
def _write_march_cleaned(spark, n=200):
    """Write a small cleaned-March parquet to config.CLEANED_DIR (tmp_path under
    conftest) so collect_events has data to read."""
    from datetime import datetime as dt
    rows = []
    for i in range(n):
        rows.append((
            dt(2024, 3, 1 + (i % 30), i % 24, (i * 7) % 60),  # pickup
            1 + (i % 50), 2 + (i % 50), float(1 + (i % 4)),    # PU, DO, pax
            i % 24, 1 + (i % 7),                                # pickup_hour, day_of_week
        ))
    schema = StructType([
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", IntegerType()),
        StructField("day_of_week", IntegerType()),
    ])
    df = spark.createDataFrame(rows, schema)
    config.CLEANED_DIR.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(
        str(config.CLEANED_DIR / f"{config.STREAM_MONTH}_cleaned.parquet"))


def test_event_ids_are_content_hashes_not_monotonic(spark):
    """Event IDs must be content hashes (stable across repartitioning), not
    monotonically_increasing_id (which is partition-layout dependent)."""
    _write_march_cleaned(spark, n=200)
    ev = event_producer.collect_events(spark, 20)
    assert len(ev) == 20
    for e in ev:
        assert e["event_id"].startswith("evt-")
        suffix = e["event_id"][4:]
        assert len(suffix) > 0 and all(c in "0123456789ABCDEFabcdef" for c in suffix)


def test_event_ids_stable_across_repartition(spark):
    """Same slice collected twice (possibly different partition layouts) must
    produce identical event IDs (BD-04)."""
    _write_march_cleaned(spark, n=200)
    a = event_producer.collect_events(spark, 15, offset=0)
    b = event_producer.collect_events(spark, 15, offset=0)
    assert [e["event_id"] for e in a] == [e["event_id"] for e in b]


def test_bounded_collect_respects_limit(spark):
    """collect_events(n) must return exactly n rows, not the full March dataset
    (BD-04: bounded driver collection)."""
    _write_march_cleaned(spark, n=200)
    n = 12
    ev = event_producer.collect_events(spark, n)
    assert len(ev) == n


def test_offset_slice_is_deterministic(spark):
    """offset-based slicing: events[offset:offset+n] must be a stable slice."""
    _write_march_cleaned(spark, n=200)
    base = event_producer.collect_events(spark, 20, offset=0)
    slid = event_producer.collect_events(spark, 10, offset=10)
    assert [e["event_id"] for e in slid] == [e["event_id"] for e in base[10:20]]


# ---------------------------------------------------------------------------
# BD-05 — streaming unit-level reliability
# ---------------------------------------------------------------------------
def test_prepare_streaming_filters_invalid_events(spark):
    schema = streaming.build_event_schema()
    rows = [
        ("e1", datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 12, 3),    # valid
        ("e2", None, 1, 2, 2.0, 12, 3),                            # null timestamp
        ("e3", datetime(2024, 3, 1, 12, 0), 999, 2, 2.0, 12, 3),   # bad location
        ("e4", datetime(2024, 3, 1, 12, 0), 1, 2, 0.0, 12, 3),     # bad passenger
        ("e5", datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 99, 3),     # bad pickup_hour
    ]
    valid = streaming.prepare_streaming_df(spark.createDataFrame(rows, schema))
    assert {r["event_id"] for r in valid.select("event_id").collect()} == {"e1"}


def test_drain_timeout_treated_as_failure(spark, monkeypatch, tmp_path):
    """_wait_for_predictions_completion must RAISE on timeout, not silently
    return (BD-05). We simulate a query that never produces output."""
    monkeypatch.setattr(config, "STREAM_OUTPUT_DIR", tmp_path / "out")
    (tmp_path / "out" / "predictions").mkdir(parents=True)

    class FakeQuery:
        name = "fake"
        isActive = True

        def exception(self):
            return None

    with pytest.raises(RuntimeError, match="timed out"):
        streaming._wait_for_predictions_completion(
            spark, FakeQuery(), expected_valid_rows=100, timeout=3, stable_checks=2)


def test_event_files_staged_outside_watched_dir(tmp_path):
    """Temp event files must be staged OUTSIDE the watched events dir (BD-05)."""
    events_dir = tmp_path / "events"
    events = [{"event_id": "evt-x", "tpep_pickup_datetime": "2024-03-01T12:00:00",
               "PULocationID": 1, "DOLocationID": 2, "passenger_count": 1.0,
               "pickup_hour": 12, "day_of_week": 6}]
    event_producer.write_event_batches(events, events_dir, batch_size=1, interval=0)
    # only the final .jsonl file should be in the watched dir, no .tmp files
    watched = list(events_dir.iterdir())
    assert all(not f.name.endswith(".tmp") for f in watched)
    assert any(f.name.endswith(".jsonl") for f in watched)
    # staging dir is a sibling, outside the watched dir
    staging = events_dir.parent / "staging"
    assert staging.exists()


# ---------------------------------------------------------------------------
# BD-06 — chronological ML split
# ---------------------------------------------------------------------------
def _cleaned_with_dates(spark):
    """A cleaned-like frame with pickup_date + ml_eligible spanning Jan + a Feb row."""
    from pyspark.sql.types import DateType, BooleanType
    rows = []
    for d in range(1, 32):  # Jan 1..31
        rows.append((float(d), float(d), date(2024, 1, d), True, 1, 2, 2.0, 12, 3))
    rows.append((float(99), float(99), date(2024, 2, 1), True, 1, 2, 2.0, 12, 3))  # Feb leak
    schema = StructType([
        StructField("trip_duration_min", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("pickup_date", DateType()),
        StructField("ml_eligible", BooleanType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", IntegerType()),
        StructField("day_of_week", IntegerType()),
    ])
    return spark.createDataFrame(rows, schema)


def test_split_boundary_jan15_train_jan16_val(spark):
    df = _cleaned_with_dates(spark)
    ml_df = ml.prepare_ml_data(df)
    train, val = ml.chronological_split(ml_df)
    assert train.filter(F.col("pickup_date") == "2024-01-15").count() > 0   # Jan15 train
    assert train.filter(F.col("pickup_date") == "2024-01-16").count() == 0  # Jan16 NOT train
    assert val.filter(F.col("pickup_date") == "2024-01-16").count() > 0     # Jan16 val
    assert val.filter(F.col("pickup_date") == "2024-01-31").count() > 0     # Jan31 val


def test_split_excludes_february_from_training(spark):
    """February must never land in training. The split puts Jan16+ in validation,
    so Feb (>= Jan16) is never in train (train = < Jan16). In the real pipeline
    only January data is passed to the split; here we inject a Feb row to prove
    it cannot reach training."""
    df = _cleaned_with_dates(spark)
    ml_df = ml.prepare_ml_data(df)
    train, val = ml.chronological_split(ml_df)
    assert train.filter(F.col("pickup_date") >= "2024-02-01").count() == 0  # never in train


def test_split_both_subsets_nonempty(spark):
    df = _cleaned_with_dates(spark)
    ml_df = ml.prepare_ml_data(df)
    train, val = ml.chronological_split(ml_df)
    assert train.count() > 0 and val.count() > 0


# ---------------------------------------------------------------------------
# BD-07 — reproducible representative DEMO subset
# ---------------------------------------------------------------------------
def _write_dated_parquet(spark, path):
    """Write a parquet with the official Yellow Taxi columns, rows spread evenly
    across Jan 1..31 (so an unbiased subset spans the month)."""
    from datetime import datetime as dt
    rows = []
    for day in range(1, 32):
        for h in range(0, 24):
            for _ in range(3):
                rows.append({
                    "VendorID": 2, "tpep_pickup_datetime": dt(2024, 1, day, h, 0),
                    "tpep_dropoff_datetime": dt(2024, 1, day, h, 30),
                    "passenger_count": 2.0, "trip_distance": 5.0, "RatecodeID": 1.0,
                    "store_and_fwd_flag": "N", "PULocationID": day,
                    "DOLocationID": day + 1, "payment_type": 1, "fare_amount": 15.0,
                    "extra": 0.0, "mta_tax": 0.5, "tip_amount": 0.0,
                    "tolls_amount": 0.0, "improvement_surcharge": 0.3,
                    "total_amount": 18.0, "congestion_surcharge": 0.0, "Airport_fee": 0.0,
                })
    pdf = pd.DataFrame(rows, columns=config.REQUIRED_COLUMNS)
    pdf["tpep_pickup_datetime"] = pdf["tpep_pickup_datetime"].astype("datetime64[us]")
    pdf["tpep_dropoff_datetime"] = pdf["tpep_dropoff_datetime"].astype("datetime64[us]")
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    pdf.to_parquet(path, index=False)
    return len(rows)


def test_demo_subset_spans_full_month(spark, tmp_path):
    """The DEMO subset must span the full month (not be biased to early dates).
    The OLD orderBy+limit code would only return early-January rows."""
    src = tmp_path / "src.parquet"
    _write_dated_parquet(spark, src)
    dest = tmp_path / "demo_subset.parquet"
    info = download_data.make_demo_subset(src, dest, n_rows=300, seed=42, spark=spark)
    assert info["rows"] == 300
    # The subset must include rows from BOTH early and late January (unbiased).
    # The OLD orderBy+limit code would only return early-January rows (max day ~1).
    df = spark.read.parquet(str(dest))
    mn = df.agg(F.min("tpep_pickup_datetime").alias("m")).first()["m"]
    mx = df.agg(F.max("tpep_pickup_datetime").alias("m")).first()["m"]
    # min should be in early Jan (<= Jan 5), max in late Jan (>= Jan 27).
    assert mn.day <= 5, f"subset biased to late dates: min day {mn.day}"
    assert mx.day >= 27, f"subset biased to early dates: max day {mx.day}"


def test_demo_subset_reproducible(spark, tmp_path):
    src = tmp_path / "src.parquet"
    _write_dated_parquet(spark, src)
    d1 = tmp_path / "d1.parquet"
    d2 = tmp_path / "d2.parquet"
    i1 = download_data.make_demo_subset(src, d1, n_rows=150, seed=42, spark=spark)
    i2 = download_data.make_demo_subset(src, d2, n_rows=150, seed=42, spark=spark)
    assert i1["rows"] == i2["rows"]
    # same membership (reproducible, not just row count)
    ids1 = {r[0] for r in spark.read.parquet(str(d1)).select("tpep_pickup_datetime").collect()}
    ids2 = {r[0] for r in spark.read.parquet(str(d2)).select("tpep_pickup_datetime").collect()}
    assert ids1 == ids2


def test_validate_parquet_handles_spark_directory(spark, tmp_path):
    """validate_parquet must handle Spark-written Parquet DIRECTORIES (BD-07)."""
    src = tmp_path / "src.parquet"
    _write_dated_parquet(spark, src)
    # Spark-written directory
    dest = tmp_path / "spark_dir"
    spark.read.parquet(str(src)).write.mode("overwrite").parquet(str(dest))
    info = download_data.validate_parquet(dest)
    assert info["is_directory"] is True
    assert info["num_rows"] > 0
    assert set(config.REQUIRED_COLUMNS).issubset(set(info["columns"]))


# ---------------------------------------------------------------------------
# BD-08 — manifest + validation
# ---------------------------------------------------------------------------
def test_manifest_records_and_checks_consistency(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "manifest.json")
    monkeypatch.setattr(config, "REPORTS_DIR", tmp_path)
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    manifest.record_stage("batch", {"cleaned_months": ["2024-01"]})
    manifest.record_stage("ml", {"selected_model": "random_forest"})
    ok, msg = manifest.stages_consistent()
    assert ok, msg


def test_manifest_detects_source_mismatch(tmp_path, monkeypatch):
    """Fixture artifacts cannot satisfy official validation: a source mismatch
    between stages (or vs the validator) is detected (BD-08)."""
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "manifest.json")
    monkeypatch.setattr(config, "REPORTS_DIR", tmp_path)
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    manifest.record_stage("batch", {"cleaned_months": ["2024-01"]})
    # simulate a later stage running as official (mismatch)
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    manifest.record_stage("ml", {"selected_model": "random_forest"})
    ok, msg = manifest.stages_consistent()
    assert not ok
    assert "mismatch" in msg.lower()


def test_validate_zones_rejects_duplicate_location_ids(tmp_path):
    """Zone lookup validation must reject duplicate LocationID keys (BD-08)."""
    bad = tmp_path / "zones.csv"
    bad.write_text("LocationID,Borough,Zone,service_zone\n1,A,Z1,S\n1,A,Z1b,S\n2,B,Z2,S\n")
    with pytest.raises(download_data.DownloadError, match="duplicate LocationID"):
        download_data.validate_zones(bad)


def test_validate_zones_rejects_missing_columns(tmp_path):
    bad = tmp_path / "zones.csv"
    bad.write_text("LocationID,Borough\n1,A\n")
    with pytest.raises(download_data.DownloadError, match="missing columns"):
        download_data.validate_zones(bad)
