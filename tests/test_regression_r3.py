"""Targeted regression tests for Round 3 review findings R3-02 through R3-06.

R3-01 (Airflow scheduler) tests are in tests/test_airflow_dag.py and verified
via actual scheduler execution.

These unit-level tests run with the shared Spark session. Integration-level
tests (interruption recovery, validation negatives) are in separate files.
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
    LongType, BooleanType, DateType,
)


# ---------------------------------------------------------------------------
# R3-03 — Event identity and chronological replay
# ---------------------------------------------------------------------------
def _write_march_cleaned(spark, n=300):
    """Write a small cleaned-March parquet with some trips sharing identical
    pre-trip features (to test distinct event IDs)."""
    from datetime import datetime as dt
    rows = []
    for i in range(n):
        # Create trips: some share identical pre-trip features but differ in
        # post-trip fields (distance, fare, drop-off time).
        pu_hour = i % 24
        dow = 1 + (i % 7)
        pu_loc = 1 + (i % 50)
        do_loc = 51 + (i % 50)
        pax = 1.0 + (i % 4)
        pu_time = dt(2024, 3, 1 + (i % 30), pu_hour, (i * 7) % 60)
        # Two trips with identical pre-trip features but different post-trip:
        drop_time = dt(2024, 3, 1 + (i % 30), pu_hour, (i * 7 + 30) % 60)
        dist = float(5 + (i % 10))
        fare = float(15 + (i % 20))
        rows.append((
            2, pu_time, drop_time, pax, dist, 1.0, "N", pu_loc, do_loc, 1,
            fare, 0.0, 0.5, 0.0, 0.0, 0.3, fare + 0.8, 0.0, 0.0,
            30.0, True, pu_hour, date(2024, 3, 1 + (i % 30)), dow,
            "Tue", "March", False, fare / dist,
        ))
    schema = StructType([
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("tpep_dropoff_datetime", TimestampType()),
        StructField("passenger_count", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", DoubleType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("Airport_fee", DoubleType()),
        StructField("trip_duration_min", DoubleType()),
        StructField("ml_eligible", BooleanType()),
        StructField("pickup_hour", IntegerType()),
        StructField("pickup_date", DateType()),
        StructField("day_of_week", IntegerType()),
        StructField("day_of_week_name", StringType()),
        StructField("month", StringType()),
        StructField("is_weekend", BooleanType()),
        StructField("fare_per_mile", DoubleType()),
    ])
    df = spark.createDataFrame(rows, schema)
    config.CLEANED_DIR.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").parquet(
        str(config.CLEANED_DIR / f"{config.STREAM_MONTH}_cleaned.parquet"))


def test_distinct_trips_identical_features_get_distinct_ids(spark):
    """R3-03: trips sharing identical pre-trip prediction features but differing
    in post-trip fields must receive DISTINCT event IDs."""
    _write_march_cleaned(spark, n=100)
    # Create a parquet with two identical pre-trip rows but different post-trip.
    from datetime import datetime as dt
    rows = [
        # Trip A and B: same pickup time, locations, pax, hour, dow
        # but different drop-off time, distance, fare
        (2, dt(2024, 3, 15, 10, 0), dt(2024, 3, 15, 10, 30), 2.0, 5.0, 1.0, "N",
         10, 20, 1, 15.0, 0.0, 0.5, 0.0, 0.0, 0.3, 18.0, 0.0, 0.0, 30.0, True,
         10, date(2024, 3, 15), 6, "Fri", "March", False, 3.0),
        (2, dt(2024, 3, 15, 10, 0), dt(2024, 3, 15, 10, 45), 2.0, 7.0, 1.0, "N",
         10, 20, 1, 22.0, 0.0, 0.5, 0.0, 0.0, 0.3, 25.0, 0.0, 0.0, 45.0, True,
         10, date(2024, 3, 15), 6, "Fri", "March", False, 22.0 / 7.0),
    ]
    schema = StructType([
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("tpep_dropoff_datetime", TimestampType()),
        StructField("passenger_count", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", DoubleType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("Airport_fee", DoubleType()),
        StructField("trip_duration_min", DoubleType()),
        StructField("ml_eligible", BooleanType()),
        StructField("pickup_hour", IntegerType()),
        StructField("pickup_date", DateType()),
        StructField("day_of_week", IntegerType()),
        StructField("day_of_week_name", StringType()),
        StructField("month", StringType()),
        StructField("is_weekend", BooleanType()),
        StructField("fare_per_mile", DoubleType()),
    ])
    df = spark.createDataFrame(rows, schema)
    df.write.mode("overwrite").parquet(
        str(config.CLEANED_DIR / f"{config.STREAM_MONTH}_cleaned.parquet"))
    events = event_producer.collect_events(spark, 2)
    assert len(events) == 2
    ids = [e["event_id"] for e in events]
    assert ids[0] != ids[1], "distinct trips with different post-trip fields must have distinct IDs"
    # Pre-trip fields are identical (emitted event should NOT contain post-trip)
    assert events[0]["PULocationID"] == events[1]["PULocationID"]
    assert events[0]["pickup_hour"] == events[1]["pickup_hour"]
    assert "trip_distance" not in events[0]
    assert "fare_amount" not in events[0]


def test_chronological_ordering(spark):
    """R3-03: events must be ordered by pickup time (chronological), not by hash."""
    _write_march_cleaned(spark, n=300)
    events = event_producer.collect_events(spark, 30)
    times = [e["tpep_pickup_datetime"] for e in events]
    assert times == sorted(times), "events must be in chronological order"


def test_event_ids_stable_across_repartition(spark):
    """R3-03: same slice collected twice must produce identical event IDs."""
    _write_march_cleaned(spark, n=300)
    a = event_producer.collect_events(spark, 20, offset=0)
    b = event_producer.collect_events(spark, 20, offset=0)
    assert [e["event_id"] for e in a] == [e["event_id"] for e in b]


def test_bounded_collect(spark):
    """R3-03: collect_events returns exactly n_events, not the full dataset."""
    _write_march_cleaned(spark, n=300)
    assert len(event_producer.collect_events(spark, 15)) == 15


# ---------------------------------------------------------------------------
# R3-02 — False drain completion rejection
# ---------------------------------------------------------------------------
def test_drain_rejects_false_completion(spark, monkeypatch, tmp_path):
    """R3-02: when the prediction count stabilizes BELOW the expected valid
    count, the drain function must RAISE (reject false completion), not return."""
    monkeypatch.setattr(config, "STREAM_OUTPUT_DIR", tmp_path / "out")
    pred_path = tmp_path / "out" / "predictions"

    # Write 200 predictions (simulating partial processing).
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("prediction", DoubleType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", LongType()),
        StructField("day_of_week", LongType()),
    ])
    rows = [(f"evt-{i:04d}", float(i), datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 12, 3)
            for i in range(200)]
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(str(pred_path))

    class FakeQuery:
        name = "fake"
        isActive = True
        def exception(self): return None

    # Expect 400 valid events but only 200 predictions persisted → must raise.
    with pytest.raises(RuntimeError, match="drain incomplete|timed out"):
        streaming._wait_for_predictions_completion(
            spark, FakeQuery(), expected_valid_rows=400, timeout=6,
            stable_checks=2, baseline_count=0)


def test_drain_accepts_correct_completion(spark, monkeypatch, tmp_path):
    """R3-02: when the count matches the expected valid count, drain succeeds."""
    monkeypatch.setattr(config, "STREAM_OUTPUT_DIR", tmp_path / "out")
    pred_path = tmp_path / "out" / "predictions"
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("prediction", DoubleType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", LongType()),
        StructField("day_of_week", LongType()),
    ])
    rows = [(f"evt-{i:04x}", float(i), datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 12, 3)
            for i in range(100)]
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(str(pred_path))

    class FakeQuery:
        name = "fake"
        isActive = True
        def exception(self): return None

    result = streaming._wait_for_predictions_completion(
        spark, FakeQuery(), expected_valid_rows=100, timeout=10,
        stable_checks=2, baseline_count=0)
    assert result == 100


def test_count_valid_events(spark):
    """R3-02: _count_valid_events correctly distinguishes valid from invalid."""
    events = [
        {"event_id": "e1", "tpep_pickup_datetime": "2024-03-01T12:00",
         "PULocationID": 1, "DOLocationID": 2, "passenger_count": 2.0,
         "pickup_hour": 12, "day_of_week": 3},  # valid
        {"event_id": "e2", "tpep_pickup_datetime": "2024-03-01T12:00",
         "PULocationID": 999, "DOLocationID": 2, "passenger_count": 2.0,
         "pickup_hour": 12, "day_of_week": 3},  # invalid location
        {"event_id": "e3", "tpep_pickup_datetime": "2024-03-01T12:00",
         "PULocationID": 1, "DOLocationID": 2, "passenger_count": 0.0,
         "pickup_hour": 12, "day_of_week": 3},  # invalid passenger
    ]
    assert streaming._count_valid_events(events) == 1


# ---------------------------------------------------------------------------
# R3-02 focused — Baseline race, zero-new-event resume, producer stop
# (issues #1–#4 from the streaming-focused review)
# ---------------------------------------------------------------------------
def _valid_event(i):
    return {"event_id": f"evt-{i:04d}",
            "tpep_pickup_datetime": "2024-03-01T12:00",
            "PULocationID": 1, "DOLocationID": 2, "passenger_count": 2.0,
            "pickup_hour": 12, "day_of_week": 3}


def _invalid_event(i):
    return {"event_id": f"bad-{i:04d}",
            "tpep_pickup_datetime": "2024-03-01T12:00",
            "PULocationID": 999, "DOLocationID": 2, "passenger_count": 2.0,
            "pickup_hour": 12, "day_of_week": 3}


def _write_events_file(path, events):
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(e, default=str) for e in events]
    path.write_text("\n".join(lines))


def test_count_valid_events_in_dir(tmp_path):
    """Issue #1/#2: count valid events across ALL published files, including
    previously-published-but-unprocessed ones."""
    events_dir = tmp_path / "events"
    events_dir.mkdir()
    _write_events_file(events_dir / "events_batch_0000.jsonl",
                       [_valid_event(0), _invalid_event(0), _valid_event(1)])
    _write_events_file(events_dir / "events_batch_0001.jsonl",
                       [_valid_event(2)])
    # 3 valid + 1 invalid across 2 files
    assert streaming._count_valid_events_in_dir(events_dir) == 3


def test_drain_expectations_no_race(tmp_path, spark, monkeypatch):
    """Issue #1: baseline and expected delta are computable BEFORE queries start.

    For a fresh-like scenario (no predictions, no published files), the baseline
    is 0 and expected_delta equals the valid new-event count. The key point:
    these are established from the events dir + new events alone, NOT by reading
    the predictions parquet after processing has begun.
    """
    events_dir = tmp_path / "events"
    pred_path = tmp_path / "predictions"
    events_dir.mkdir()
    pred_path.mkdir()
    new_events = [_valid_event(i) for i in range(200)] + [_invalid_event(0)]
    baseline, delta, total = streaming._compute_drain_expectations(
        spark, new_events, events_dir, pred_path)
    assert baseline == 0       # nothing processed yet
    assert total == 200        # 200 valid new events
    assert delta == 200        # drain must observe 200 new predictions


def test_zero_resume_accounts_for_unprocessed(tmp_path, spark, monkeypatch):
    """Issue #2: zero-new-event resume with previously-published-but-unprocessed
    events must have expected_delta > 0 (the drain waits for them, instead of
    returning immediately)."""
    events_dir = tmp_path / "events"
    pred_path = tmp_path / "predictions"
    events_dir.mkdir()
    pred_path.mkdir()
    # 200 valid events published but NONE processed yet (interrupted before the
    # query ran).
    _write_events_file(events_dir / "events_batch_0000.jsonl",
                       [_valid_event(i) for i in range(200)])
    baseline, delta, total = streaming._compute_drain_expectations(
        spark, [], events_dir, pred_path)  # resume_new_events=0 → events=[]
    assert baseline == 0       # nothing processed
    assert total == 200        # 200 valid events sitting in published files
    assert delta == 200        # drain must wait for ALL 200 unprocessed events


def test_zero_resume_partial_processed(tmp_path, spark, monkeypatch):
    """Issue #2: zero-new-event resume when SOME published events were already
    processed. expected_delta must equal the unprocessed remainder."""
    events_dir = tmp_path / "events"
    pred_path = tmp_path / "predictions"
    events_dir.mkdir()
    # 200 valid events published
    _write_events_file(events_dir / "events_batch_0000.jsonl",
                       [_valid_event(i) for i in range(200)])
    # 100 already processed (predictions parquet has 100 rows)
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("prediction", DoubleType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", LongType()),
        StructField("day_of_week", LongType()),
    ])
    rows = [(f"evt-{i:04d}", float(i), datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 12, 3)
            for i in range(100)]
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(str(pred_path))
    baseline, delta, total = streaming._compute_drain_expectations(
        spark, [], events_dir, pred_path)
    assert baseline == 100     # 100 already processed
    assert total == 200        # 200 valid events in files
    assert delta == 100        # drain must wait for the remaining 100


def test_drain_expectations_resume_with_new_and_unprocessed(tmp_path, spark):
    """Issue #1/#2 combined: resume with new events AND previously-unprocessed
    events. expected_total = existing valid + new valid; delta accounts for both."""
    events_dir = tmp_path / "events"
    pred_path = tmp_path / "predictions"
    events_dir.mkdir()
    pred_path.mkdir()
    # 200 valid events published, 100 already processed
    _write_events_file(events_dir / "events_batch_0000.jsonl",
                       [_valid_event(i) for i in range(200)])
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("prediction", DoubleType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", LongType()),
        StructField("day_of_week", LongType()),
    ])
    rows = [(f"evt-{i:04d}", float(i), datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 12, 3)
            for i in range(100)]
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(str(pred_path))
    # 50 new valid events to publish this run
    new_events = [_valid_event(200 + i) for i in range(50)]
    baseline, delta, total = streaming._compute_drain_expectations(
        spark, new_events, events_dir, pred_path)
    assert baseline == 100
    assert total == 250        # 200 existing + 50 new
    assert delta == 150        # 100 unprocessed + 50 new


def test_producer_stop_event_prevents_further_publication(tmp_path):
    """Issue #3: setting stop_event halts the producer before all batches are
    written (producer timeout prevents further event publication)."""
    import threading
    import time as _time
    events_dir = tmp_path / "events"
    events_dir.mkdir()
    events = [_valid_event(i) for i in range(600)]
    stop_event = threading.Event()
    result = {"files": -1, "written": -1}

    def _produce():
        f, w = event_producer.write_event_batches(
            events, events_dir, config.EVENT_BATCH_SIZE, 5.0,
            stop_event=stop_event)
        result["files"] = f
        result["written"] = w

    t = threading.Thread(target=_produce, daemon=True)
    t.start()
    _time.sleep(3)  # let it write ~1 batch (5s interval)
    stop_event.set()
    t.join(timeout=10)
    assert not t.is_alive(), "producer should have stopped after stop_event"
    assert result["files"] >= 1, "should have written at least 1 batch"
    assert result["files"] < 3, (
        f"stop_event should have prevented all 3 batches, wrote {result['files']}")


def test_gradual_publication_with_nonzero_interval(tmp_path):
    """Issue #4: a non-zero interval publishes files gradually (genuine
    micro-batch arrival), not all at once. The elapsed time must reflect the
    interval between batches."""
    import time as _time
    events_dir = tmp_path / "events"
    events_dir.mkdir()
    events = [_valid_event(i) for i in range(600)]
    interval = 1.0
    t0 = _time.time()
    files, written = event_producer.write_event_batches(
        events, events_dir, config.EVENT_BATCH_SIZE, interval)
    elapsed = _time.time() - t0
    assert files == 3
    assert written == 600
    # 3 batches with 1.0s interval → at least 2.0s elapsed (2 gaps between 3)
    assert elapsed >= 2.0 * interval, (
        f"gradual publication should take >= {2*interval:.1f}s, took {elapsed:.1f}s")
    # And not absurdly slow (sanity upper bound)
    assert elapsed < 3.0 * interval + 5.0


def test_demo_config_has_nonzero_interval():
    """Issue #4: the demonstration configuration uses a non-zero replay interval
    for gradual publication (genuine micro-batch execution)."""
    assert config.EVENT_INTERVAL_SEC > 0, (
        "EVENT_INTERVAL_SEC must be > 0 for gradual publication / genuine "
        "micro-batch execution")


# ---------------------------------------------------------------------------
# R3-04 — Replay interruption and recovery
# ---------------------------------------------------------------------------
def test_replay_state_atomic_write(monkeypatch, tmp_path):
    """R3-04: replay state is written atomically (no .tmp files left)."""
    monkeypatch.setattr(config, "REPLAY_STATE_PATH", tmp_path / "replay_state.json")
    streaming._save_replay_state({"emitted_event_ids": ["e1"], "cumulative_count": 1})
    assert config.REPLAY_STATE_PATH.exists()
    assert not list(tmp_path.glob("*.tmp"))  # no temp files left
    data = json.loads(config.REPLAY_STATE_PATH.read_text())
    assert data["cumulative_count"] == 1


def test_reconcile_detects_stale_state(tmp_path, monkeypatch):
    """R3-04: reconciliation detects when files have more events than state."""
    monkeypatch.setattr(config, "EVENTS_DIR", tmp_path / "events")
    events_dir = tmp_path / "events"
    events_dir.mkdir(parents=True)
    # Write 2 batch files with 200 events each = 400 events
    for i in range(2):
        batch = []
        for j in range(200):
            batch.append(json.dumps({"event_id": f"evt-{i*200+j:04d}",
                                      "tpep_pickup_datetime": "2024-03-01T12:00"}))
        (events_dir / f"events_batch_{i:04d}.jsonl").write_text("\n".join(batch))
    # State says only 200 (stale — crash happened after publishing 2nd batch)
    state = {"emitted_event_ids": [f"evt-{i:04d}" for i in range(200)],
             "cumulative_count": 200}
    reconciled = streaming._reconcile_replay_state(events_dir, state)
    assert reconciled["cumulative_count"] == 400  # reconciled to actual files
    assert len(reconciled["emitted_event_ids"]) == 400


# ---------------------------------------------------------------------------
# R3-05 — Manifest execution ID + artifact identity
# ---------------------------------------------------------------------------
def test_manifest_has_execution_id(monkeypatch, tmp_path):
    """R3-05: new_execution creates a manifest with a unique execution ID."""
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "manifest.json")
    monkeypatch.setattr(config, "REPORTS_DIR", tmp_path)
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    exec_id = manifest.new_execution(input_fingerprint={"2024-01": 1000})
    assert exec_id is not None and len(exec_id) == 12
    m = manifest.load_manifest()
    assert m["execution_id"] == exec_id
    assert m["input_fingerprint"]["2024-01"] == 1000


def test_stages_share_execution_id(monkeypatch, tmp_path):
    """R3-05: stages recorded after new_execution share the same execution ID."""
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "manifest.json")
    monkeypatch.setattr(config, "REPORTS_DIR", tmp_path)
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    manifest.new_execution()
    manifest.record_stage("batch", {"rows": 1000})
    manifest.record_stage("ml", {"model": "rf"})
    manifest.record_stage("streaming", {"preds": 600})
    ok, msg = manifest.stages_consistent()
    assert ok, msg
    m = manifest.load_manifest()
    ids = {s["execution_id"] for s in m["stages"].values()}
    assert len(ids) == 1  # all same execution


def test_stale_artifacts_rejected(monkeypatch, tmp_path):
    """R3-05: a new execution rejects artifacts from a previous execution."""
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "manifest.json")
    monkeypatch.setattr(config, "REPORTS_DIR", tmp_path)
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    # Old execution
    manifest.new_execution()
    manifest.record_stage("batch", {"rows": 1000})
    manifest.record_stage("ml", {"model": "rf"})
    # New execution (overwrites manifest)
    new_exec = manifest.new_execution()
    manifest.record_stage("batch", {"rows": 2000})
    # ml stage from old execution is gone; only batch exists
    m = manifest.load_manifest()
    assert "ml" not in m["stages"]
    ok, msg = manifest.stages_consistent()
    # batch is consistent with itself, but ml is missing
    assert "ml" in str(manifest.required_stages())


def test_model_fingerprint_distinguishes_models(spark):
    """R3-05: different models produce different fingerprints."""
    from pyspark.ml.regression import LinearRegression, RandomForestRegressor
    lr = ml.build_lr_pipeline().fit(spark.createDataFrame(
        [], ml.prepare_ml_data(spark.createDataFrame(
            [], StructType([StructField("pickup_hour", IntegerType())]))).schema
    )) if False else None  # just test the function with mock models

    # Use actual model objects from training-like data
    # Build two different pipeline models
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
    from pyspark.ml.regression import LinearRegression, RandomForestRegressor

    # Create small training data
    rows = [(float(i), 10 + i % 20, 20 + i % 20, float(1 + i % 4), i % 24, 1 + i % 7)
            for i in range(100)]
    schema = StructType([
        StructField("trip_duration_min", DoubleType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", IntegerType()),
        StructField("day_of_week", IntegerType()),
    ])
    train = spark.createDataFrame(rows, schema)

    def build_pipeline(model):
        return Pipeline(stages=[
            StringIndexer(inputCol="PULocationID", outputCol="pu_idx", handleInvalid="keep"),
            StringIndexer(inputCol="DOLocationID", outputCol="do_idx", handleInvalid="keep"),
            OneHotEncoder(inputCols=["pu_idx", "do_idx"], outputCols=["pu_vec", "do_vec"]),
            VectorAssembler(inputCols=["pickup_hour", "day_of_week", "passenger_count", "pu_vec", "do_vec"],
                            outputCol="features"),
            model,
        ]).fit(train)

    lr_model = build_pipeline(LinearRegression(featuresCol="features", labelCol="trip_duration_min"))
    rf_model = build_pipeline(RandomForestRegressor(featuresCol="features", labelCol="trip_duration_min", numTrees=5))
    fp_lr = ml._model_fingerprint(lr_model)
    fp_rf = ml._model_fingerprint(rf_model)
    assert fp_lr != fp_rf, "different models must have different fingerprints"


# ---------------------------------------------------------------------------
# R3-06 — No auto-fallback in notebook; source/mode-aware validation
# ---------------------------------------------------------------------------
def test_missing_official_data_fails(monkeypatch, tmp_path):
    """R3-06: missing official data (no fixture opt-in) fails clearly."""
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    monkeypatch.setenv("NYC_TAXI_MODE", "DEMO")
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "DEMO_DIR", tmp_path / "demo")
    monkeypatch.setattr(config, "FIXTURE_DIR", tmp_path / "fixtures")
    monkeypatch.setattr(config, "ZONES_PATH", tmp_path / "raw" / config.ZONES_FILENAME)
    with pytest.raises(FileNotFoundError) as exc:
        config.assert_inputs_available()
    assert "NYC_TAXI_USE_FIXTURE" in str(exc.value)


def test_missing_february_detected(monkeypatch, tmp_path):
    """R3-06: missing February is detected (not just January)."""
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    monkeypatch.setattr(config, "FIXTURE_DIR", tmp_path / "fixtures")
    (tmp_path / "fixtures").mkdir(parents=True)
    # Write January + March + zones, but NOT February
    for month in ("2024-01", "2024-03"):
        fname = config.DATASETS[month]["filename"].replace(".parquet", "_fixture.parquet")
        (tmp_path / "fixtures" / fname).write_text("dummy")
    (tmp_path / "fixtures" / config.ZONES_FILENAME).write_text("dummy")
    assert not config.input_files_present()  # February missing


def test_missing_zones_detected(monkeypatch, tmp_path):
    """R3-06: missing zone lookup is detected."""
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    monkeypatch.setattr(config, "FIXTURE_DIR", tmp_path / "fixtures")
    (tmp_path / "fixtures").mkdir(parents=True)
    for month in config.DATASETS:
        fname = config.DATASETS[month]["filename"].replace(".parquet", "_fixture.parquet")
        (tmp_path / "fixtures" / fname).write_text("dummy")
    # No zones file
    assert not config.input_files_present()


def test_fixture_opt_in_does_not_override_explicit_official(monkeypatch):
    """R3-06: existing fixture files don't change the source when official is
    explicitly selected (NYC_TAXI_USE_FIXTURE=0)."""
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    assert config.use_fixture() is False  # explicit official


def test_validate_parquet_checks_column_types(spark, tmp_path):
    """R3-06: validate_parquet rejects wrong column types, not just missing names."""
    # Write a parquet with correct columns but wrong type for VendorID
    pdf = pd.DataFrame({
        "VendorID": ["a", "b"],  # string, should be int
        "tpep_pickup_datetime": pd.to_datetime(["2024-01-01", "2024-01-02"]),
        "tpep_dropoff_datetime": pd.to_datetime(["2024-01-01T00:30", "2024-01-02T00:30"]),
        "passenger_count": [2.0, 3.0], "trip_distance": [5.0, 6.0],
        "RatecodeID": [1.0, 1.0], "store_and_fwd_flag": ["N", "N"],
        "PULocationID": [1, 2], "DOLocationID": [3, 4], "payment_type": [1, 1],
        "fare_amount": [15.0, 20.0], "extra": [0.0, 0.0], "mta_tax": [0.5, 0.5],
        "tip_amount": [0.0, 0.0], "tolls_amount": [0.0, 0.0],
        "improvement_surcharge": [0.3, 0.3], "total_amount": [18.0, 23.0],
        "congestion_surcharge": [0.0, 0.0], "Airport_fee": [0.0, 0.0],
    })
    pdf["tpep_pickup_datetime"] = pdf["tpep_pickup_datetime"].astype("datetime64[us]")
    pdf["tpep_dropoff_datetime"] = pdf["tpep_dropoff_datetime"].astype("datetime64[us]")
    path = tmp_path / "bad_types.parquet"
    pdf.to_parquet(path, index=False)
    with pytest.raises(download_data.DownloadError, match="type mismatch"):
        download_data.validate_parquet(path)
