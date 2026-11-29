"""End-to-end integration test — runs the complete DEMO pipeline via the CLI
entry points in subprocesses (isolated Spark processes).

Run with::

    pytest tests/test_integration.py -m integration

(slower ~2 min). It is excluded from the default fast suite and from CI.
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


def _run(args, timeout):
    r = subprocess.run(
        [sys.executable] + args, cwd=str(ROOT), env=_env(),
        capture_output=True, text=True, timeout=timeout,
    )
    assert r.returncode == 0, (
        f"command failed: {args}\n--- stdout ---\n{r.stdout[-3000:]}"
        f"\n--- stderr ---\n{r.stderr[-3000:]}"
    )
    return r


def test_complete_demo_pipeline_executes():
    # Clean previous artifacts (these dirs are gitignored).
    shutil.rmtree(ROOT / "outputs", ignore_errors=True)
    shutil.rmtree(ROOT / "models", ignore_errors=True)
    shutil.rmtree(ROOT / "data" / "fixtures", ignore_errors=True)

    _run(["-m", "src.fixture_data", "--rows-jan", "4000", "--rows-feb", "2000", "--rows-mar", "1200"], 120)
    _run(["-m", "src.batch_processing"], 300)
    _run(["-m", "src.machine_learning"], 300)
    _run(["-m", "src.streaming", "--max-batches", "4", "--drain-timeout", "90"], 300)
    _run(["-m", "src.validate_outputs"], 120)

    val = json.loads((ROOT / "outputs" / "reports" / "validation_report.json").read_text())
    assert val["overall"] == "PASS"
    assert val["checks_passed"] == val["checks_total"]

    sp = json.loads((ROOT / "outputs" / "reports" / "streaming_progress.json").read_text())
    assert sp["micro_batches_with_data"] >= 2
    assert sp["predictions_persisted"] > 0

    ml = json.loads((ROOT / "outputs" / "reports" / "ml_metrics.json").read_text())
    assert ml["selected_model"] in ("linear_regression", "random_forest")
    assert (ROOT / "models" / "trip_duration_model").exists()

    # batch→ML→streaming integration: predictions use the saved model
    assert (ROOT / "outputs" / "streaming" / "output" / "predictions").exists()
    assert (ROOT / "outputs" / "cleaned" / "2024-01_cleaned.parquet").exists()
