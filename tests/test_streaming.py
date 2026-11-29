"""Tests for src/streaming.py + src/event_producer.py — schema, validation, atomic writes.

The full readStream/writeStream query is exercised end-to-end in
``test_integration.py`` (subprocess). These unit tests cover the pieces that can
be tested quickly with the shared Spark session.
"""
import json

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

from src import streaming
from src import event_producer, config
from datetime import datetime


def test_event_schema_explicit():
    schema = streaming.build_event_schema()
    fields = {f.name: f.dataType for f in schema.fields}
    assert isinstance(fields["tpep_pickup_datetime"], TimestampType)
    assert isinstance(fields["PULocationID"], LongType)
    assert isinstance(fields["event_id"], StringType)
    assert isinstance(fields["passenger_count"], DoubleType)


def _raw(spark):
    schema = streaming.build_event_schema()
    rows = [
        ("e1", datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 12, 3),    # valid
        ("e2", None, 1, 2, 2.0, 12, 3),                            # null timestamp
        ("e3", datetime(2024, 3, 1, 12, 0), 999, 2, 2.0, 12, 3),   # bad location
        ("e4", datetime(2024, 3, 1, 12, 0), 1, 2, 0.0, 12, 3),     # bad passenger
        ("e5", datetime(2024, 3, 1, 12, 0), 1, 2, 2.0, 99, 3),     # bad pickup_hour
    ]
    return spark.createDataFrame(rows, schema)


def test_prepare_streaming_filters_invalid(spark):
    valid = streaming.prepare_streaming_df(_raw(spark))
    ids = {r["event_id"] for r in valid.select("event_id").collect()}
    assert ids == {"e1"}  # only the fully-valid event survives


def test_write_event_batch_atomic_and_correct(tmp_path):
    events = [
        {"event_id": "evt-1", "tpep_pickup_datetime": "2024-03-01T12:00:00",
         "PULocationID": 1, "DOLocationID": 2, "passenger_count": 2.0,
         "pickup_hour": 12, "day_of_week": 6},
        {"event_id": "evt-2", "tpep_pickup_datetime": "2024-03-01T12,30:00".replace(",", ":"),
         "PULocationID": 3, "DOLocationID": 4, "passenger_count": 1.0,
         "pickup_hour": 12, "day_of_week": 6},
    ]
    dest = tmp_path / "events_batch_0000.jsonl"
    event_producer.write_event_batch(events, dest)
    assert dest.exists()
    lines = dest.read_text().strip().split("\n")
    assert len(lines) == 2
    parsed = [json.loads(l) for l in lines]
    assert parsed[0]["event_id"] == "evt-1"
    assert parsed[1]["PULocationID"] == 3


def test_write_event_batches_multiple_files(tmp_path):
    events = [{"event_id": f"evt-{i}", "tpep_pickup_datetime": "2024-03-01T12:00:00",
               "PULocationID": 1, "DOLocationID": 2, "passenger_count": 1.0,
               "pickup_hour": 12, "day_of_week": 6} for i in range(5)]
    files, written = event_producer.write_event_batches(
        events, tmp_path, batch_size=2, interval=0)
    assert files == 3          # batches of 2,2,1
    assert written == 5
    # no partial .tmp files left behind
    assert list(tmp_path.glob("*.tmp")) == []
