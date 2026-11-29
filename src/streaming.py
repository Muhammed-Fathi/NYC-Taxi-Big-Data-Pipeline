"""Task 2 (part 2) — Spark Structured Streaming consumer.

Reads pickup-event JSON files written by :mod:`src.event_producer` with a
genuine ``readStream``/``writeStream`` Structured Streaming query, prepares the
same pre-trip features used in training, loads the saved Spark ML
``PipelineModel`` to predict trip duration in real time, and computes
windowed + per-zone aggregations with watermarking.

Design points required by the project
-------------------------------------
* Explicit streaming schema (JSON source requires one).
* Input validation and invalid-event handling.
* Multiple micro-batches (``maxFilesPerTrigger=1`` + a gradual producer).
* Events arriving *after* the query has started (producer runs in a thread).
* Persistent checkpoints (so a restart does not duplicate outputs).
* Bounded, graceful termination (no hanging query) — suitable for notebook
  Run All, tests, and Airflow.
* Watermarking + tumbling windows for real-time demand aggregation.

Time semantics
--------------
* **Historical event time** = ``tpep_pickup_datetime`` (when the trip started).
* **Simulated arrival time** = when the producer writes the event file.
* **Processing time** = when Spark processes the micro-batch.

Because this is a bounded replay of historical events, the watermark must be
generous enough not to discard valid replayed events (default 30 min).
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import threading
import time
from pathlib import Path
from typing import Any

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

from src import config
from src import event_producer
from src.machine_learning import load_model


def build_event_schema() -> StructType:
    """Explicit schema for the JSON pickup-event stream."""
    return StructType([
        StructField("event_id", StringType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("passenger_count", DoubleType()),
        StructField("pickup_hour", LongType()),
        StructField("day_of_week", LongType()),
    ])


def prepare_streaming_df(raw_df):
    """Validate events and keep the pre-trip feature columns the model expects.

    Invalid events (null timestamps, out-of-range locations/passengers) are
    filtered out; their count is reported via the produced-vs-processed delta.
    """
    valid = (
        raw_df
        .filter(F.col("tpep_pickup_datetime").isNotNull())
        .filter(F.col("PULocationID").between(config.LOCATION_ID_MIN, config.LOCATION_ID_MAX))
        .filter(F.col("DOLocationID").between(config.LOCATION_ID_MIN, config.LOCATION_ID_MAX))
        .filter(F.col("passenger_count").between(config.MIN_PASSENGERS, config.MAX_PASSENGERS))
        .filter(F.col("pickup_hour").between(0, 23))
        .filter(F.col("day_of_week").between(1, 7))
        .withColumn("passenger_count", F.col("passenger_count").cast(DoubleType()))
    )
    return valid


def _clear_dir(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def _fresh_cleanup() -> None:
    """Remove events, staging, checkpoints, outputs and replay state for a
    brand-new demonstration run."""
    for d in (config.EVENTS_DIR, config.STAGING_DIR, config.CHECKPOINT_DIR,
              config.STREAM_OUTPUT_DIR):
        _clear_dir(d)
    for sub in ("predictions", "aggregates", "aggregates_streaming"):
        (config.STREAM_OUTPUT_DIR / sub).mkdir(parents=True, exist_ok=True)
    if config.REPLAY_STATE_PATH.exists():
        config.REPLAY_STATE_PATH.unlink()


def _prog_num_input(p: Any) -> int:
    """numInputRows from a progress entry (dict or object, PySpark-version safe)."""
    if isinstance(p, dict):
        return int(p.get("numInputRows", 0))
    return int(getattr(p, "numInputRows", 0))


def _prog_batch_id(p: Any) -> Any:
    """batchId from a progress entry (dict or object)."""
    if isinstance(p, dict):
        return p.get("batchId")
    return getattr(p, "batchId", None)


def _is_valid_event(e: dict) -> bool:
    """Whether an event dict would pass the streaming validation filter
    (``prepare_streaming_df``). Used to establish the **expected** prediction
    count so drain completion can be verified against it (R3-02)."""
    pu = e.get("PULocationID")
    do = e.get("DOLocationID")
    pax = e.get("passenger_count")
    ph = e.get("pickup_hour")
    dow = e.get("day_of_week")
    ts = e.get("tpep_pickup_datetime")
    return (ts is not None
            and pu is not None and config.LOCATION_ID_MIN <= pu <= config.LOCATION_ID_MAX
            and do is not None and config.LOCATION_ID_MIN <= do <= config.LOCATION_ID_MAX
            and pax is not None and config.MIN_PASSENGERS <= pax <= config.MAX_PASSENGERS
            and ph is not None and 0 <= ph <= 23
            and dow is not None and 1 <= dow <= 7)


def _count_valid_events(events: list[dict]) -> int:
    """Count how many collected events would pass the streaming validation filter
    (``prepare_streaming_df``). This establishes the **expected** prediction
    count so drain completion can be verified against it (R3-02)."""
    return sum(1 for e in events if _is_valid_event(e))


def _count_valid_events_in_dir(events_dir: Path) -> int:
    """Count valid events across ALL published event batch files.

    This is the **expected cumulative valid-event set** — including events
    published by prior runs that may not yet have been processed by the
    streaming query (interrupted resume). Combined with the baseline prediction
    count (already-processed), it lets the drain verify exact reconciliation
    after processing, including previously-published-but-unprocessed events
    (R3-02 focused fix: baseline race + zero-new-event resume).
    """
    if not events_dir.exists():
        return 0
    n = 0
    for f in sorted(events_dir.glob("events_batch_*.jsonl")):
        try:
            for line in f.read_text().splitlines():
                line = line.strip()
                if line:
                    ev = json.loads(line)
                    if _is_valid_event(ev):
                        n += 1
        except Exception:
            continue  # skip unreadable files (atomic writes make this rare)
    return n


def _count_predictions(spark: SparkSession, pred_path: Path) -> int:
    """Count persisted predictions, tolerating a missing or mid-commit parquet."""
    if not pred_path.exists():
        return 0
    try:
        return spark.read.parquet(str(pred_path)).count()
    except Exception:
        return 0


def _compute_drain_expectations(spark: SparkSession, events: list[dict],
                                events_dir: Path,
                                pred_path: Path) -> tuple[int, int, int]:
    """Establish the drain target BEFORE processing starts (no race).

    Returns ``(baseline_count, expected_delta, expected_total)`` where:

    * ``baseline_count`` = predictions already persisted from prior runs
      (measured BEFORE queries start, so it cannot include this run's output).
    * ``expected_total`` = valid events across ALL published files (including
      previously-published-but-unprocessed) + valid new events to publish.
    * ``expected_delta`` = ``expected_total - baseline_count`` — the number of
      NEW predictions the drain must observe this run.

    This fixes the baseline race (issue #1): previously the baseline was
    measured AFTER queries started and events were published, so it could
    include this run's predictions, yielding an incorrect (too-small) delta.
    It also fixes zero-new-event resume (issue #2): if prior-published events
    were never processed, ``expected_delta`` is non-zero and the drain waits
    for them instead of returning immediately.
    """
    baseline_count = _count_predictions(spark, pred_path)
    expected_valid_existing = _count_valid_events_in_dir(events_dir)
    expected_valid_new = _count_valid_events(events)
    expected_total = expected_valid_existing + expected_valid_new
    expected_delta = max(0, expected_total - baseline_count)
    return baseline_count, expected_delta, expected_total


def _wait_for_predictions_completion(spark: SparkSession, q_pred: StreamingQuery,
                                    expected_valid_rows: int, timeout: int,
                                    stable_checks: int = 3,
                                    q_agg: StreamingQuery | None = None,
                                    baseline_count: int = 0) -> int:
    """Wait until the predictions query has drained all currently-available input.

    Review finding R3-02 corrections:
    * Completion is verified **against the expected valid event count**, not
      merely by count stability. If the count stabilizes BELOW the expected
      valid count, the function **raises** (rejects false completion).
    * The persisted predictions count is polled until stable (no increase for
      ``stable_checks`` consecutive checks), then the **delta** (current −
      baseline) is checked against ``expected_valid_rows``. The baseline
      accounts for predictions from prior runs (resume), so the check works
      for both fresh and resume runs.
    * Duplicate prediction event IDs are detected and rejected.
    * The aggregation query is also checked for failure.
    * A timeout is treated as **failure** (raises), never a silent return.
    * Query exceptions are surfaced immediately.
    * ``expected_valid_rows == 0`` (pure resume) returns immediately after a
      short health check.
    """
    if expected_valid_rows == 0:
        # Pure resume: nothing to process; just verify the query is healthy.
        time.sleep(2)
        exc = q_pred.exception()
        if exc is not None:
            raise RuntimeError(f"predictions query '{q_pred.name}' failed: {exc}")
        if q_agg is not None:
            exc_a = q_agg.exception()
            if exc_a is not None:
                raise RuntimeError(f"aggregate query failed: {exc_a}")
        return baseline_count

    pred_path = config.STREAM_OUTPUT_DIR / "predictions"
    deadline = time.time() + timeout
    prev = -1
    stable = 0
    final_count = baseline_count
    while time.time() < deadline and q_pred.isActive:
        exc = q_pred.exception()
        if exc is not None:
            raise RuntimeError(f"predictions query '{q_pred.name}' failed: {exc}")
        # Also check the aggregation query for failure (R3-02).
        if q_agg is not None:
            exc_a = q_agg.exception()
            if exc_a is not None:
                raise RuntimeError(f"aggregate query failed: {exc_a}")
        try:
            cur = spark.read.parquet(str(pred_path)).count() if pred_path.exists() else 0
        except Exception:
            cur = prev  # parquet may be mid-commit; retry next iteration
        # R3-02: Only accept stability when the count matches the expected
        # valid count. If the count stabilizes BELOW the expected count (e.g.,
        # some micro-batches haven't been processed yet due to the trigger
        # interval), keep waiting — do NOT declare false completion.
        target = baseline_count + expected_valid_rows
        if cur == prev:
            stable += 1
            if stable >= stable_checks and cur == target:
                final_count = cur
                break
            # If stable but NOT at target, reset stability after a grace period
            # to avoid premature timeout on a slow-but-progressing query.
            if stable >= stable_checks and cur != target:
                # Give it one more trigger interval, then reset.
                stable = 0
        else:
            stable = 0
        prev = cur
        final_count = cur
        time.sleep(2)  # 2s poll: reduces CPU contention with the streaming query
    else:
        # loop exited via deadline (timeout) without reaching target
        delta = final_count - baseline_count
        raise RuntimeError(
            f"predictions drain timed out: {delta} new predictions persisted "
            f"for {expected_valid_rows} expected valid events within {timeout}s")

    # R3-02: Final verification against the expected valid count (delta).
    delta = final_count - baseline_count
    if delta != expected_valid_rows:
        raise RuntimeError(
            f"drain incomplete (false completion rejected): {delta} new "
            f"predictions persisted but {expected_valid_rows} valid events "
            f"were expected. {expected_valid_rows - delta} events unprocessed.")

    # R3-02: Verify no duplicate prediction event IDs (across ALL predictions).
    if pred_path.exists():
        try:
            pdf = spark.read.parquet(str(pred_path))
            if "event_id" in pdf.columns:
                distinct = pdf.select("event_id").distinct().count()
                dupes = final_count - distinct
                if dupes > 0:
                    raise RuntimeError(
                        f"{dupes} duplicate prediction event IDs detected "
                        f"(count={final_count}, distinct={distinct})")
        except RuntimeError:
            raise
        except Exception:
            pass  # parquet may be mid-commit; non-critical here

    return final_count


def start_queries(spark: SparkSession, model: PipelineModel) -> tuple[StreamingQuery, StreamingQuery]:
    """Start BOTH queries with **persistent checkpoints** (review finding BD-05).

    * q_pred: per-event predictions → parquet (append), checkpointed.
    * q_agg: windowed + per-zone aggregations → parquet (append) with watermark,
      checkpointed. (The previous memory sink had no checkpoint and lost state
      on restart.) Append mode with a watermark emits finalized windows and is
      checkpoint-restartable.

    R3-04: If the second query (q_agg) fails to start, the first query (q_pred)
    is stopped before the exception propagates, so no query leaks.
    """
    raw = (
        spark.readStream
        .schema(build_event_schema())
        .option("maxFilesPerTrigger", 1)            # one micro-batch per file
        .option("cleanSource", "off")               # keep source files (resume)
        .json(str(config.EVENTS_DIR))
    )
    valid = prepare_streaming_df(raw)

    # --- q1: per-event predictions (real-time model inference) ---
    predicted = model.transform(valid).select(
        "event_id", "tpep_pickup_datetime", "PULocationID", "DOLocationID",
        "passenger_count", "pickup_hour", "day_of_week", "prediction",
    )
    q_pred = (
        predicted.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", str(config.STREAM_OUTPUT_DIR / "predictions"))
        .option("checkpointLocation", str(config.CHECKPOINT_DIR / "predictions"))
        .trigger(processingTime="2 seconds")
        .queryName("taxi_predictions")
        .start()
    )

    # --- q2: windowed + per-zone aggregations (watermarked, checkpointed) ---
    # R3-04: if q_agg fails to start, stop q_pred before propagating the error
    # so no query leaks.
    try:
        agg = (
            model.transform(valid)
            .withWatermark("tpep_pickup_datetime", f"{config.STREAM_WATERMARK_MIN} minutes")
            .groupBy(
                F.window("tpep_pickup_datetime", f"{config.STREAM_AGG_WINDOW_MIN} minutes"),
                F.col("PULocationID"),
            )
            .agg(
                F.count("*").alias("trip_count"),
                F.avg("prediction").alias("avg_pred_duration_min"),
                F.max("prediction").alias("max_pred_duration_min"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "PULocationID", "trip_count",
                F.round("avg_pred_duration_min", 2).alias("avg_pred_duration_min"),
                F.round("max_pred_duration_min", 2).alias("max_pred_duration_min"),
            )
        )
        q_agg = (
            agg.writeStream
            .outputMode("append")
            .format("parquet")
            .option("path", str(config.STREAM_OUTPUT_DIR / "aggregates_streaming"))
            .option("checkpointLocation", str(config.CHECKPOINT_DIR / "aggregates"))
            .trigger(processingTime="2 seconds")
            .queryName("taxi_aggregates")
            .start()
        )
    except Exception:
        # R3-04: q_agg failed to start — stop q_pred so it doesn't leak.
        _stop_query(q_pred)
        raise
    return q_pred, q_agg


def _stop_query(q: StreamingQuery | None) -> None:
    """Best-effort stop of a streaming query (used in finally)."""
    if q is None:
        return
    try:
        if q.isActive:
            q.stop()
    except Exception:
        pass


def compute_authoritative_aggregates(spark: SparkSession) -> dict[str, Any]:
    """Compute the authoritative windowed + per-zone aggregates from the
    persisted predictions as a **batch** job.

    The streaming aggregate query (q_agg) demonstrates real windowed aggregation
    with watermarking and is checkpoint-restartable, but append-mode windows only
    finalize once the watermark passes them — the last window of a bounded replay
    may not be emitted before the query stops. This batch finalization over the
    persisted (deduplicated) predictions guarantees **complete, deterministic**
    aggregate totals after any restart (review finding BD-05, test #5). The
    result is written to ``aggregates/`` and is what the validator checks.
    """
    pred_path = config.STREAM_OUTPUT_DIR / "predictions"
    if not pred_path.exists():
        return {"aggregate_rows": 0}
    preds = spark.read.parquet(str(pred_path))
    # Deduplicate by event_id (defensive: checkpoint already prevents dupes).
    preds = preds.dropDuplicates(["event_id"])
    agg = (
        preds.groupBy(
            F.window("tpep_pickup_datetime", f"{config.STREAM_AGG_WINDOW_MIN} minutes"),
            F.col("PULocationID"),
        )
        .agg(
            F.count("*").alias("trip_count"),
            F.avg("prediction").alias("avg_pred_duration_min"),
            F.max("prediction").alias("max_pred_duration_min"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "PULocationID", "trip_count",
            F.round("avg_pred_duration_min", 2).alias("avg_pred_duration_min"),
            F.round("max_pred_duration_min", 2).alias("max_pred_duration_min"),
        )
        .orderBy(F.desc("trip_count"))
    )
    out_path = config.STREAM_OUTPUT_DIR / "aggregates"
    if out_path.exists():
        shutil.rmtree(out_path)
    agg.write.mode("overwrite").parquet(str(out_path))
    n = agg.count()
    return {"aggregate_rows": int(n), "aggregates_path": str(out_path)}


def _load_replay_state() -> dict[str, Any]:
    """Durable replay accounting: which event IDs have been emitted."""
    if config.REPLAY_STATE_PATH.exists():
        try:
            return json.loads(config.REPLAY_STATE_PATH.read_text())
        except Exception:
            pass
    return {"emitted_event_ids": [], "cumulative_count": 0}


def _save_replay_state(state: dict[str, Any]) -> None:
    """Atomically write the replay state (R3-04).

    Writes to a temp file then ``os.replace`` into place, so a crash during the
    write cannot leave a corrupt/partial state file. This is critical for
    interruption recovery: if the process fails after publishing event files
    but before saving state, a subsequent resume must not start from a stale
    offset and publish duplicates.
    """
    import tempfile
    config.REPLAY_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    state_to_write = dict(state)
    state_to_write["last_saved_at"] = _now_iso()
    data = json.dumps(state_to_write, default=str)
    fd, tmp = tempfile.mkstemp(
        dir=str(config.REPLAY_STATE_PATH.parent),
        suffix=".tmp", prefix="replay_state_")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(data)
        os.replace(tmp, str(config.REPLAY_STATE_PATH))  # atomic
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _reconcile_replay_state(events_dir: Path,
                            replay_state: dict[str, Any]) -> dict[str, Any]:
    """Reconcile replay state against actual published event files (R3-04).

    If the process was interrupted after publishing files but before saving
    state, the state's ``cumulative_count`` will be stale (lower than the actual
    number of published events). This function reads all published event files,
    collects their event IDs, and updates the state to match reality. This
    prevents a resume from starting at a stale offset and publishing duplicates.

    Returns the reconciled state.
    """
    if not events_dir.exists():
        return replay_state
    actual_ids: set[str] = set()
    for f in sorted(events_dir.glob("events_batch_*.jsonl")):
        try:
            for line in f.read_text().splitlines():
                line = line.strip()
                if line:
                    ev = json.loads(line)
                    eid = ev.get("event_id")
                    if eid:
                        actual_ids.add(eid)
        except Exception:
            continue  # skip unreadable files (shouldn't happen with atomic writes)
    state_ids = set(replay_state.get("emitted_event_ids", []))
    if actual_ids != state_ids:
        # Actual published files are the source of truth.
        replay_state["emitted_event_ids"] = sorted(actual_ids)
        replay_state["cumulative_count"] = len(actual_ids)
    return replay_state


def run_streaming_core(spark: SparkSession, model: PipelineModel,
                       fresh: bool = True,
                       max_batches: int | None = config.EVENT_MAX_BATCHES,
                       resume_new_events: int = 0,
                       drain_timeout: int = 120,
                       producer_timeout: int | None = None) -> dict[str, Any]:
    """Run a bounded streaming demonstration using an existing Spark session.

    Does NOT stop the Spark session (the caller owns it) so the notebook can
    cover batch + ML + streaming in a single session.

    Reliability (review finding BD-05):
    * Both queries have persistent checkpoints.
    * Drain is proven (processed >= expected input) or raises on timeout.
    * The producer runs in a thread with a timeout; its exceptions propagate.
    * Both queries are stopped in a ``finally`` block (guaranteed cleanup).
    * A durable ``replay_state.json`` records emitted event IDs for safe resume.
    * Current-run and cumulative counts are reported separately.
    """
    config.ensure_dirs()
    if fresh:
        _fresh_cleanup()
    q_pred = q_agg = None
    try:
        # Durable replay accounting for resume.
        replay_state = _load_replay_state() if not fresh else {"emitted_event_ids": [], "cumulative_count": 0}
        if fresh:
            n_events = (max_batches or config.EVENT_MAX_BATCHES) * config.EVENT_BATCH_SIZE
            offset = 0
        else:
            # R3-04: Reconcile replay state against actual published files
            # before computing the offset. This handles interrupted runs where
            # files were published but the state wasn't saved.
            replay_state = _reconcile_replay_state(config.EVENTS_DIR, replay_state)
            offset = int(replay_state.get("cumulative_count", 0))
            n_events = resume_new_events
        events = event_producer.collect_events(spark, n_events, offset=offset) if n_events > 0 else []
        produced = len(events)

        # Validate that newly selected events do not duplicate already-emitted IDs.
        already = set(replay_state.get("emitted_event_ids", []))
        new_ids = [e["event_id"] for e in events]
        dupes = [eid for eid in new_ids if eid in already]
        if dupes:
            raise RuntimeError(
                f"resume would emit duplicate event IDs ({len(dupes)}); "
                f"checkpoint/replay state is inconsistent.")

        print(f"[streaming] collected {produced} events to replay "
              f"(fresh={fresh}, offset={offset})")

        # Establish the drain target BEFORE starting queries (issue #1: baseline
        # race). Previously the baseline was measured AFTER queries started and
        # events were published, so it could include this run's predictions,
        # yielding an incorrect (too-small) delta. Now we measure baseline
        # (already-processed predictions) and the expected cumulative valid-event
        # set (valid events across ALL published files + new events) before any
        # processing begins. This also fixes issue #2: a zero-new-event resume
        # with previously-published-but-unprocessed events has expected_delta > 0,
        # so the drain waits for them instead of returning immediately.
        pred_path = config.STREAM_OUTPUT_DIR / "predictions"
        baseline_count, expected_delta, expected_total = _compute_drain_expectations(
            spark, events, config.EVENTS_DIR, pred_path)
        print(f"[streaming] drain target: baseline={baseline_count}, "
              f"expected_delta={expected_delta}, expected_total={expected_total}")

        # Start queries FIRST so events arrive after the query has started.
        q_pred, q_agg = start_queries(spark, model)

        # Producer thread with timeout + exception propagation.
        start_batch = 0 if fresh else _count_existing_batches()
        producer_result: dict[str, Any] = {"files_written": 0, "events_written": 0}
        producer_exc: list[BaseException] = []

        if events:
            # R3-04: Incremental atomic replay-state saving. After each batch is
            # published, update and atomically save the replay state, so an
            # interrupted run (crash after publishing files but before the final
            # state save) can be safely resumed without duplicate publication.
            _state_lock = threading.Lock()

            def _on_batch_written(batch_ids):
                with _state_lock:
                    current = _load_replay_state()
                    emitted = set(current.get("emitted_event_ids", []))
                    emitted.update(batch_ids)
                    current["emitted_event_ids"] = sorted(emitted)
                    current["cumulative_count"] = len(emitted)
                    current["last_run_at"] = _now_iso()
                    _save_replay_state(current)

            def _produce():
                try:
                    files, written = event_producer.write_event_batches(
                        events, config.EVENTS_DIR, config.EVENT_BATCH_SIZE,
                        config.EVENT_INTERVAL_SEC, start_batch=start_batch,
                        on_batch_written=_on_batch_written,
                        stop_event=_stop_event)
                    producer_result.update({"files_written": files, "events_written": written})
                except BaseException as e:  # propagate from the thread
                    producer_exc.append(e)

            _stop_event = threading.Event()
            t = threading.Thread(target=_produce, daemon=True)
            t.start()
            pto = producer_timeout if producer_timeout is not None else (
                max(30, len(events) // max(config.EVENT_BATCH_SIZE, 1) *
                    max(config.EVENT_INTERVAL_SEC, 0.1) + 30))
            t.join(timeout=pto)
            if t.is_alive():
                # Issue #3: signal the producer to stop publishing immediately,
                # then give it a brief grace period to observe the event and
                # exit its sleep/write loop before raising.
                _stop_event.set()
                t.join(timeout=5)
                raise RuntimeError(
                    f"producer thread did not finish within {pto}s "
                    f"(wrote {producer_result.get('events_written')} events)")
        else:
            print("[streaming] resume run — no new events to emit")

        # Drain: wait for the predictions query to process all available input.
        # The baseline and expected delta were established BEFORE queries started
        # (issue #1: no race). The drain verifies the prediction count reaches
        # baseline + expected_delta, rejecting false completion (R3-02) and
        # waiting for previously-published-but-unprocessed events (issue #2).
        predictions_count = _wait_for_predictions_completion(
            spark, q_pred, expected_valid_rows=expected_delta,
            timeout=drain_timeout, q_agg=q_agg,
            baseline_count=baseline_count)

        # Give the aggregate query a short grace period to flush finalized windows.
        grace_deadline = time.time() + 5
        while time.time() < grace_deadline and q_agg.isActive:
            exc = q_agg.exception()
            if exc is not None:
                raise RuntimeError(f"aggregate query failed: {exc}")
            time.sleep(1)

        progress = q_pred.recentProgress
        n_microbatches = len([p for p in progress if _prog_num_input(p) > 0])
        # input_rows_processed = predictions actually written (accurate; the
        # recentProgress sum can undercount micro-batches).
        input_rows_total = predictions_count

        if producer_exc:
            raise RuntimeError(f"producer failed: {producer_exc[0]}")

        # Update durable replay state.
        cumulative = offset + produced
        replay_state["emitted_event_ids"] = sorted(already | set(new_ids))
        replay_state["cumulative_count"] = cumulative
        replay_state["last_run_at"] = _now_iso()
        _save_replay_state(replay_state)

        # Authoritative aggregates (batch over persisted predictions).
        agg_info = compute_authoritative_aggregates(spark)

        # Cumulative predictions persisted across all runs (re-read from parquet
        # so a resume run reports the true cumulative count, not just this run's).
        pred_path = config.STREAM_OUTPUT_DIR / "predictions"
        pred_count = 0
        if pred_path.exists():
            pred_count = spark.read.parquet(str(pred_path)).count()

        invalid = max(0, produced - predictions_count)

        result = {
            "data_source": config.data_source_label(),
            "fresh_run": fresh,
            "events_produced_this_run": produced,
            "cumulative_events_emitted": cumulative,
            "micro_batches_with_data": n_microbatches,
            "input_rows_processed_this_run": input_rows_total,
            "predictions_persisted": pred_count,
            "invalid_events_filtered": invalid,
            "aggregate_rows": agg_info.get("aggregate_rows", 0),
            "checkpoint_dir": str(config.CHECKPOINT_DIR),
            "predictions_path": str(pred_path),
            "aggregates_path": str(config.STREAM_OUTPUT_DIR / "aggregates"),
            "aggregates_streaming_path": str(config.STREAM_OUTPUT_DIR / "aggregates_streaming"),
            "replay_state_path": str(config.REPLAY_STATE_PATH),
            "producer": producer_result,
            "watermark_minutes": config.STREAM_WATERMARK_MIN,
            "window_minutes": config.STREAM_AGG_WINDOW_MIN,
            "drain_verified": True,  # reaching here means drain completed (timeout raises)
            "time_semantics": {
                "event_time": "tpep_pickup_datetime (historical trip start)",
                "arrival_time": "when the producer writes the event file",
                "processing_time": "when Spark runs the micro-batch",
            },
            "note": "Historical March replay — not a live NYC taxi feed.",
        }
        with open(config.STREAM_PROGRESS_PATH, "w") as f:
            json.dump(result, f, indent=2, default=str)
        # Record this stage in the run manifest (artifact provenance, BD-08).
        from src import manifest
        manifest.record_stage("streaming", {
            "fresh_run": fresh,
            "events_produced_this_run": produced,
            "cumulative_events_emitted": cumulative,
            "predictions_persisted": pred_count,
            "micro_batches_with_data": n_microbatches,
            "aggregate_rows": agg_info.get("aggregate_rows", 0),
            "model_path": str(config.MODEL_PATH),
        })
        print(f"[streaming] micro-batches: {n_microbatches}, "
              f"predictions(cumulative): {pred_count}, aggregates: {agg_info.get('aggregate_rows', 0)}, "
              f"drain_verified: {result['drain_verified']}")
        print(f"[streaming] progress -> {config.STREAM_PROGRESS_PATH}")
        return result
    finally:
        # Guaranteed cleanup: stop both queries even on failure (BD-05).
        _stop_query(q_agg)
        _stop_query(q_pred)


def run_streaming(mode: str | None = None, fresh: bool = True,
                  max_batches: int | None = config.EVENT_MAX_BATCHES,
                  resume_new_events: int = 0,
                  drain_timeout: int = 120) -> dict[str, Any]:
    """Run a bounded streaming demonstration (creates and stops its own Spark
    session). Used by the Airflow DAG and the CLI. The notebook calls
    :func:`run_streaming_core` instead so it can reuse one session."""
    spark = config.get_spark("NYC_Taxi_Streaming", mode=mode, enable_ui=True)
    try:
        model = load_model(spark)
        print("[streaming] loaded model:", config.MODEL_PATH)
        return run_streaming_core(
            spark, model, fresh=fresh, max_batches=max_batches,
            resume_new_events=resume_new_events, drain_timeout=drain_timeout)
    finally:
        spark.stop()


def _count_existing_batches() -> int:
    """Number of event batch files already present (used for batch file naming
    on resume — the actual replay offset comes from the durable replay state)."""
    if not config.EVENTS_DIR.exists():
        return 0
    return len(list(config.EVENTS_DIR.glob("events_batch_*.jsonl")))


def _now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the bounded streaming demonstration.")
    parser.add_argument("--mode", choices=["DEMO", "FULL"], default=None)
    parser.add_argument("--fresh", choices=["true", "false"], default="true",
                        help="true = brand-new run; false = resume from checkpoint/replay state")
    parser.add_argument("--max-batches", type=int, default=config.EVENT_MAX_BATCHES)
    parser.add_argument("--resume-new-events", type=int, default=0,
                        help="when resuming, how many NEW events to emit (0 = pure resume)")
    parser.add_argument("--drain-timeout", type=int, default=120)
    args = parser.parse_args()
    run_streaming(mode=args.mode, fresh=(args.fresh == "true"),
                  max_batches=args.max_batches,
                  resume_new_events=args.resume_new_events,
                  drain_timeout=args.drain_timeout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
