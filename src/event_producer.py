"""Task 2 (part 1) — Historical event producer.

Replays actual March 2024 taxi records as JSON pickup-event files, published
gradually and atomically so the Spark Structured Streaming consumer can process
them as they arrive.

⚠️ This is a **historical real-time replay**, NOT a live external NYC taxi feed.
The events are real (or fixture) historical records re-emitted into the
streaming source. This is clearly disclosed in the notebook and reports.

Only information appropriate for the prediction scenario is included in each
event (pre-trip fields). Post-trip fields (actual drop-off time, duration,
distance, fare, tip, tolls, total) are deliberately excluded.
"""
from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src import config

# Pre-trip fields emitted in each event (no leakage of post-trip information).
EVENT_COLUMNS = [
    "event_id", "tpep_pickup_datetime", "PULocationID", "DOLocationID",
    "passenger_count", "pickup_hour", "day_of_week",
]


def collect_events(spark: SparkSession, n_events: int, offset: int = 0) -> list[dict]:
    """Collect a **bounded, deterministic** slice of March pickup events.

    Review finding R3-03 corrections:
    * Event IDs are content hashes of **all source-record fields** (including
      post-trip fields like drop-off time, distance, fare), so distinct
      historical trips that share identical pre-trip prediction features still
      receive **distinct** event identities. Post-trip fields are used ONLY for
      source-record identity — they are NOT included in the emitted event or the
      ML feature vector.
    * Replay ordering is **chronological** by pickup time (primary), with the
      deterministic event ID as tie-breaker. This prevents hash-ordered replay
      from treating otherwise-valid historical events as late data under the
      watermark.
    * Selection (offset + limit) is applied in Spark via ``orderBy().limit()``
      (distributed top-N, no single-partition window) before collect — driver
      memory is bounded by ``offset + n_events``, never the full March dataset.
    * Event IDs are stable across restart and repartitioning (content-based
      ``xxhash64``, not ``monotonically_increasing_id``).

    The streaming producer is inherently a **bounded demonstration** that
    replays a configurable slice of March; full historical processing happens in
    the batch/ML stages, not here (documented in the README).
    """
    march = spark.read.parquet(
        str(config.CLEANED_DIR / f"{config.STREAM_MONTH}_cleaned.parquet"))

    # Hash ALL available columns for source-record identity (R3-03). This
    # includes post-trip fields (drop-off, distance, fare, etc.) that
    # distinguish trips sharing identical pre-trip prediction features. Only
    # pre-trip fields are emitted in EVENT_COLUMNS.
    identity_cols = [F.col(c).cast("string") for c in march.columns]
    hashed = march.withColumn(
        "event_id",
        F.concat(
            F.lit("evt-"),
            F.hex(F.xxhash64(*identity_cols)),
        ),
    )
    # Chronological ordering: pickup time primary, event_id tie-breaker (R3-03).
    # orderBy().limit(N) is a distributed top-N (no full shuffle, no
    # single-partition window). We collect offset + n_events rows and slice in
    # Python, so only a bounded number of rows reach the driver.
    limit_n = offset + n_events
    selected = (
        hashed
        .orderBy(F.col("tpep_pickup_datetime"), F.col("event_id"))
        .limit(limit_n)
        .select(*EVENT_COLUMNS, F.col("tpep_pickup_datetime"))
    )
    rows = selected.collect()  # bounded: at most offset + n_events rows
    # Sort in Python to guarantee deterministic order after collect.
    rows.sort(key=lambda r: (r["tpep_pickup_datetime"] or "", r["event_id"]))
    out: list[dict] = []
    for r in rows[offset:]:  # deterministic slice
        d = r.asDict()
        ts = d["tpep_pickup_datetime"]
        d["tpep_pickup_datetime"] = ts.isoformat() if ts is not None else None
        out.append(d)
    return out


def _staging_dir(events_dir: Path) -> Path:
    """A staging directory OUTSIDE the watched events dir.

    Review finding BD-05: temporary event files written inside the watched
    ``EVENTS_DIR`` can be seen by Spark's ``readStream`` before the atomic
    rename completes. We stage ``.tmp`` files in a sibling directory and then
    ``os.replace`` them into the watched dir, so the watcher only ever sees
    complete files.
    """
    staging = Path(events_dir).parent / "staging"
    staging.mkdir(parents=True, exist_ok=True)
    return staging


def write_event_batch(events: list[dict], dest: Path,
                      staging: Path | None = None) -> None:
    """Write one batch file atomically.

    The file is first written to a ``.tmp`` path in ``staging`` (outside the
    watched input directory) and then ``os.replace``-d into ``dest``, so Spark's
    streaming file source never observes a partial file.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(staging) if staging else _staging_dir(dest.parent)
    staging.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", dir=str(staging), suffix=".tmp", delete=False
    ) as tmp:
        for ev in events:
            tmp.write(json.dumps(ev, default=str) + "\n")
        tmp_path = tmp.name
    os.replace(tmp_path, dest)  # atomic rename → watcher sees only complete files


def write_event_batches(events: list[dict], events_dir: Path,
                        batch_size: int, interval: float,
                        start_batch: int = 0,
                        on_batch_written=None,
                        stop_event=None) -> tuple[int, int]:
    """Gradually publish event batches at ``interval`` seconds apart.

    Returns (files_written, events_written). Designed to run in a background
    thread while the streaming query is active, so events arrive after the
    query has started. Every file is staged outside the watched dir and moved
    in atomically.

    If ``on_batch_written`` is provided, it is called after each batch file is
    published, with the list of event IDs in that batch. This enables
    **incremental atomic replay-state saving** (R3-04): if the process is
    interrupted after publishing some files but before the final state save,
    the state file already reflects the published batches.

    If ``stop_event`` (a :class:`threading.Event`) is provided, the producer
    checks it before writing each batch and stops immediately when it is set.
    This guarantees a producer **timeout** prevents further event publication
    (the caller sets the event when the timeout fires).
    """
    events_dir = Path(events_dir)
    events_dir.mkdir(parents=True, exist_ok=True)
    staging = _staging_dir(events_dir)
    files = 0
    written = 0
    idx = start_batch
    for i in range(0, len(events), batch_size):
        if stop_event is not None and stop_event.is_set():
            break
        batch = events[i: i + batch_size]
        fname = events_dir / f"events_batch_{idx:04d}.jsonl"
        write_event_batch(batch, fname, staging=staging)
        files += 1
        written += len(batch)
        idx += 1
        if on_batch_written is not None:
            on_batch_written([e["event_id"] for e in batch if "event_id" in e])
        if interval > 0 and not (stop_event is not None and stop_event.is_set()):
            time.sleep(interval)
    return files, written


def replay_events(spark: SparkSession | None = None,
                  n_events: int | None = None,
                  batch_size: int = config.EVENT_BATCH_SIZE,
                  interval: float = config.EVENT_INTERVAL_SEC,
                  max_batches: int | None = config.EVENT_MAX_BATCHES,
                  start_batch: int = 0,
                  offset: int = 0,
                  own_spark: bool = True) -> dict[str, Any]:
    """Collect + publish events. When ``own_spark`` is True a Spark session is
    created and stopped here (CLI usage); otherwise the caller's session is used
    (used by the streaming runner which collects events before starting the
    stream)."""
    if max_batches is not None:
        n_events = n_events or (max_batches * batch_size)
    else:
        n_events = n_events or batch_size

    if spark is None:
        spark = config.get_spark("NYC_Taxi_Producer", enable_ui=False)
    events = collect_events(spark, n_events, offset=offset)
    files, written = write_event_batches(
        events, config.EVENTS_DIR, batch_size, interval, start_batch=start_batch)
    result = {
        "data_source": config.data_source_label(),
        "events_collected": len(events),
        "files_written": files,
        "events_written": written,
        "events_dir": str(config.EVENTS_DIR),
        "note": "Historical March replay — not a live NYC taxi feed.",
    }
    print(f"[producer] wrote {written} events in {files} batch files -> {config.EVENTS_DIR}")
    if own_spark:
        spark.stop()
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Replay March taxi events as JSON files.")
    parser.add_argument("--batch-size", type=int, default=config.EVENT_BATCH_SIZE)
    parser.add_argument("--interval", type=float, default=config.EVENT_INTERVAL_SEC)
    parser.add_argument("--max-batches", type=int, default=config.EVENT_MAX_BATCHES)
    args = parser.parse_args()
    replay_events(batch_size=args.batch_size, interval=args.interval,
                  max_batches=args.max_batches)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
