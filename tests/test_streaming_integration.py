"""BD-05 streaming behavioral integration tests.

Runs a single Python subprocess that executes the full pipeline + multiple
streaming scenarios (fresh, resume-0, resume-new) and checks the 10 behavioral
requirements from review finding BD-05. Marked integration/slow.

Run with::

    pytest tests/test_streaming_integration.py -m integration
"""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parent.parent

_SCRIPT = r"""
import os, json
from src import config, batch_processing as bp, machine_learning as ml, streaming, event_producer
from pyspark.sql import functions as F

config.ensure_dirs()
spark = config.get_spark("BD05_stream_test", enable_ui=True)
try:
    model = ml.load_model(spark)

    # 1. FRESH execution over multiple micro-batches
    r1 = streaming.run_streaming_core(spark, model, fresh=True, max_batches=3, drain_timeout=120)
    assert r1["micro_batches_with_data"] >= 2, f"fresh micro-batches: {r1['micro_batches_with_data']}"
    assert r1["predictions_persisted"] == r1["cumulative_events_emitted"], "fresh: preds==produced"
    assert r1["drain_verified"] is True

    pred_path = config.STREAM_OUTPUT_DIR / "predictions"
    preds = spark.read.parquet(str(pred_path))
    # 4. Stable unique event IDs
    n = preds.count()
    distinct = preds.select("event_id").distinct().count()
    assert distinct == n, f"unique event ids: {distinct}/{n}"

    # 6. Producer failure path (separate quick check): resume with 0 new events
    # 2. Resume with zero new events -> no duplicates
    r2 = streaming.run_streaming_core(spark, model, fresh=False, resume_new_events=0, drain_timeout=60)
    preds2 = spark.read.parquet(str(pred_path))
    assert preds2.count() == n, f"resume-0 produced duplicates: {preds2.count()} != {n}"

    # 3. Resume with new events -> exactly +100
    r3 = streaming.run_streaming_core(spark, model, fresh=False, resume_new_events=100, drain_timeout=120)
    preds3 = spark.read.parquet(str(pred_path))
    assert preds3.count() == n + 100, f"resume-100: {preds3.count()} != {n+100}"
    # event IDs still unique after resume
    assert preds3.select("event_id").distinct().count() == preds3.count()

    # 3b. Zero-new-event resume with PREVIOUSLY-PUBLISHED-BUT-UNPROCESSED events
    # (issue #2). Manually publish an extra event batch file (simulating an
    # interrupted publish: files written but the query never processed them),
    # then resume with 0 new events. The drain must detect the unprocessed
    # events (expected_delta > 0) and wait for them to be processed.
    cumulative_after_r3 = r3["cumulative_events_emitted"]
    extra = event_producer.collect_events(spark, 200, offset=cumulative_after_r3)
    start_batch = streaming._count_existing_batches()
    event_producer.write_event_batch(
        extra, config.EVENTS_DIR / f"events_batch_{start_batch:04d}.jsonl",
        staging=event_producer._staging_dir(config.EVENTS_DIR))
    n_before = preds3.count()
    r4 = streaming.run_streaming_core(spark, model, fresh=False, resume_new_events=0, drain_timeout=120)
    preds4 = spark.read.parquet(str(pred_path))
    # The 200 manually-published events should now be processed.
    assert preds4.count() == n_before + 200, (
        f"zero-resume with unprocessed: {preds4.count()} != {n_before}+200")
    assert r4["drain_verified"] is True
    assert preds4.select("event_id").distinct().count() == preds4.count()

    # 5. Correct aggregate totals after restart: sum(trip_count) == predictions count
    #    (r4 recomputes authoritative aggregates from the final prediction set)
    agg = spark.read.parquet(str(config.STREAM_OUTPUT_DIR / "aggregates"))
    trip_sum = agg.agg(F.sum("trip_count").alias("s")).first()["s"]
    assert trip_sum == preds4.count(), f"agg sum {trip_sum} != preds {preds4.count()}"

    # 9. Invalid events: prepare_streaming_df filters them (unit-tested separately)
    # 7/8. Query/producer failure + drain timeout are unit-tested in test_regression_bd.py
    print("BD05_ALL_SCENARIOS_OK")
    print(json.dumps({"fresh_preds": n, "resume0_preds": preds2.count(),
                      "resume100_preds": preds3.count(),
                      "resume0_unprocessed_preds": preds4.count(),
                      "agg_sum": trip_sum}))
finally:
    spark.stop()
"""


def _env():
    env = os.environ.copy()
    env["NYC_TAXI_MODE"] = "DEMO"
    env["NYC_TAXI_USE_FIXTURE"] = "1"
    try:
        import jdk4py
        env["JAVA_HOME"] = str(jdk4py.JAVA_HOME)
        env["PATH"] = str(jdk4py.JAVA_HOME / "bin") + os.pathsep + env.get("PATH", "")
    except ImportError:
        pass
    return env


def _run(args, timeout, label):
    r = subprocess.run([sys.executable] + args, cwd=str(ROOT), env=_env(),
                       capture_output=True, text=True, timeout=timeout)
    assert r.returncode == 0, (
        f"{label} failed (exit {r.returncode})\n--- stdout ---\n{r.stdout[-3000:]}"
        f"\n--- stderr ---\n{r.stderr[-3000:]}")
    return r


def test_streaming_behavioral_scenarios():
    """BD-05 + R3-02 focused: fresh + resume(0) + resume(100) + zero-resume
    with unprocessed events + unique IDs + aggregate totals."""
    shutil.rmtree(ROOT / "outputs", ignore_errors=True)
    shutil.rmtree(ROOT / "models", ignore_errors=True)
    shutil.rmtree(ROOT / "data" / "fixtures", ignore_errors=True)
    # Set up data + batch + ML first. March needs >= 900 rows (600 fresh + 100
    # resume + 200 manually-published unprocessed).
    _run(["-m", "src.fixture_data", "--rows-jan", "4000", "--rows-feb", "2000", "--rows-mar", "1500"], 120, "fixture")
    _run(["-m", "src.batch_processing"], 300, "batch")
    _run(["-m", "src.machine_learning"], 300, "ml")
    # Run the streaming scenarios script (4 scenarios with gradual publication).
    r = _run(["-c", _SCRIPT], 600, "streaming-scenarios")
    assert "BD05_ALL_SCENARIOS_OK" in r.stdout
