"""Tests for src/download_data.py — pure validation helpers (no network needed)."""
import hashlib

import pandas as pd
import pytest

from src import config, download_data


def test_compute_sha256(tmp_path):
    p = tmp_path / "f.bin"
    p.write_bytes(b"hello world")
    assert download_data.compute_sha256(p) == hashlib.sha256(b"hello world").hexdigest()


def _write_mini_parquet(path, rows=2):
    df = pd.DataFrame([{c: 0 for c in config.REQUIRED_COLUMNS} for _ in range(rows)])
    df["store_and_fwd_flag"] = "N"
    df["tpep_pickup_datetime"] = pd.Series(
        pd.to_datetime(["2024-01-01 12:00"] * rows)).astype("datetime64[us]")
    df["tpep_dropoff_datetime"] = pd.Series(
        pd.to_datetime(["2024-01-01 12:30"] * rows)).astype("datetime64[us]")
    df.to_parquet(path, index=False)
    return path


def test_validate_parquet_ok(tmp_path):
    p = _write_mini_parquet(tmp_path / "t.parquet", rows=3)
    info = download_data.validate_parquet(p)
    assert info["num_rows"] == 3
    assert set(config.REQUIRED_COLUMNS).issubset(set(info["columns"]))


def test_validate_parquet_missing_column(tmp_path):
    df = pd.DataFrame({"VendorID": [1, 2]})
    p = tmp_path / "bad.parquet"
    df.to_parquet(p, index=False)
    with pytest.raises(download_data.DownloadError):
        download_data.validate_parquet(p)


def test_download_file_unreachable_raises(tmp_path):
    # A closed local port must raise DownloadError quickly (no hang, no silent skip).
    with pytest.raises(download_data.DownloadError):
        download_data.download_file("http://127.0.0.1:9/x", tmp_path / "out")

@pytest.mark.parametrize("arrow_type,values,accepted", [
    ("string", ["N", "Y"], True),
    ("large_string", ["N", "Y"], True),
    ("int64", [0, 1], False),
    ("binary", [b"N", b"Y"], False),
])
def test_official_flag_arrow_type(tmp_path, arrow_type, values, accepted):
    import pyarrow as pa
    import pyarrow.parquet as pq

    p = _write_mini_parquet(tmp_path / "flag.parquet")
    table = pq.read_table(p)
    index = table.schema.get_field_index("store_and_fwd_flag")
    table = table.set_column(index, "store_and_fwd_flag",
                             pa.array(values, type=getattr(pa, arrow_type)()))
    pq.write_table(table, p)
    assert str(pq.ParquetFile(p).schema_arrow.field("store_and_fwd_flag").type) == arrow_type
    if accepted:
        assert download_data.validate_parquet(p)["num_rows"] == 2
    else:
        with pytest.raises(download_data.DownloadError, match="type mismatch"):
            download_data.validate_parquet(p)


def test_large_string_spark_compatibility(tmp_path, spark):
    import pyarrow as pa
    import pyarrow.parquet as pq

    p = _write_mini_parquet(tmp_path / "large_string.parquet")
    table = pq.read_table(p)
    index = table.schema.get_field_index("store_and_fwd_flag")
    table = table.set_column(index, "store_and_fwd_flag",
                             pa.array(["N", "Y"], type=pa.large_string()))
    pq.write_table(table, p)
    assert download_data.validate_parquet(p)["num_rows"] == 2
    df = spark.read.parquet(str(p))
    assert df.schema["store_and_fwd_flag"].dataType.simpleString() == "string"
    assert {row[0] for row in df.select("store_and_fwd_flag").collect()} == {"N", "Y"}


@pytest.mark.parametrize("failure_stage", ["download", "validation"])
def test_download_failure_stage_and_provenance(tmp_path, monkeypatch, capsys, failure_stage):
    raw = tmp_path / "raw"
    raw.mkdir()
    monkeypatch.setattr(config, "RAW_DIR", raw)
    monkeypatch.setattr(config, "ZONES_PATH", raw / "zones.csv")
    monkeypatch.setattr(config, "DATASETS", {
        "2024-01": {"url": "https://example.invalid/trip", "filename": "trip.parquet",
                    "month": "January 2024", "role": "training"}
    })
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    monkeypatch.setenv("NYC_TAXI_MODE", "FULL")
    monkeypatch.setattr(config, "ensure_dirs", lambda: None)

    def fake_download(url, dest):
        if dest == config.ZONES_PATH:
            dest.write_text("LocationID,Borough,Zone,service_zone\n1,Test,Test,Test\n")
            return dest
        if failure_stage == "download":
            raise download_data.DownloadError("simulated network failure")
        pd.DataFrame({"VendorID": [1]}).to_parquet(dest, index=False)
        return dest

    monkeypatch.setattr(download_data, "download_file", fake_download)
    prov = download_data.download_all("FULL")
    entry = prov["datasets"]["2024-01"]
    assert prov["blocked"] is True
    assert entry["status"] == "blocked"
    assert entry["failure_stage"] == failure_stage
    assert prov["zones"]["status"] == "ok"
    if failure_stage == "validation":
        assert "missing required columns" in entry["error"]
        assert entry["size_bytes"] > 0
        assert entry["sha256"] == download_data.compute_sha256(raw / "trip.parquet")
    else:
        assert "simulated network failure" in entry["error"]
        assert "sha256" not in entry
    assert "network-egress restriction" not in capsys.readouterr().err
