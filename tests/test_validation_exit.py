"""BD-02 + BD-08 validation exit-code and negative tests (subprocess).

Verifies that ``python -m src.validate_outputs`` exits 0 on a passing pipeline
and non-zero on a failing one (review finding BD-02), plus negative tests where
outputs are deliberately corrupted (BD-08).

Marked integration/slow (runs the full fixture pipeline).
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


def _env(use_fixture="1"):
    env = os.environ.copy()
    env["NYC_TAXI_MODE"] = "DEMO"
    env["NYC_TAXI_USE_FIXTURE"] = use_fixture
    try:
        import jdk4py
        env["JAVA_HOME"] = str(jdk4py.JAVA_HOME)
        env["PATH"] = str(jdk4py.JAVA_HOME / "bin") + os.pathsep + env.get("PATH", "")
    except ImportError:
        pass
    return env


def _run(args, timeout=300, use_fixture="1"):
    return subprocess.run([sys.executable] + args, cwd=str(ROOT), env=_env(use_fixture),
                          capture_output=True, text=True, timeout=timeout)


_SETUP_SCRIPT = r"""
import os, subprocess, sys
ROOT = os.environ["_TEST_ROOT"]
ENV = dict(os.environ)
steps = [
    ["-m", "src.fixture_data", "--rows-jan", "4000", "--rows-feb", "2000", "--rows-mar", "1200"],
    ["-m", "src.batch_processing"],
    ["-m", "src.machine_learning"],
    ["-m", "src.streaming", "--max-batches", "3", "--drain-timeout", "120"],
]
for args in steps:
    r = subprocess.run([sys.executable] + args, cwd=ROOT, env=ENV,
                       capture_output=True, text=True, timeout=400)
    if r.returncode != 0:
        sys.stderr.write(f"setup step failed: {args}\n{r.stderr[-3000:]}\n")
        sys.exit(1)
"""


def _setup_pipeline():
    """Build a full fixture pipeline (data→batch→ML→streaming) fresh, in a single
    subprocess that chains the steps sequentially (avoids spawning multiple Spark
    sessions concurrently from the test process)."""
    shutil.rmtree(ROOT / "outputs", ignore_errors=True)
    shutil.rmtree(ROOT / "models", ignore_errors=True)
    shutil.rmtree(ROOT / "data" / "fixtures", ignore_errors=True)
    env = _env()
    env["_TEST_ROOT"] = str(ROOT)
    r = subprocess.run(
        [sys.executable, "-c", _SETUP_SCRIPT],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=900)
    assert r.returncode == 0, f"setup failed\n{r.stderr[-3000:]}"


def _validate(use_fixture="1"):
    return _run(["-m", "src.validate_outputs"], timeout=120, use_fixture=use_fixture)


def test_validate_exit_zero_on_pass():
    """BD-02: a passing pipeline → exit 0."""
    _setup_pipeline()
    r = _validate()
    assert r.returncode == 0, f"expected exit 0\n{r.stdout[-1500:]}"
    assert "overall=PASS" in r.stdout


def test_validate_exit_nonzero_on_missing_model():
    """BD-02/BD-08: deleting the model → exit non-zero (validator rejects)."""
    _setup_pipeline()
    shutil.rmtree(ROOT / "models" / "trip_duration_model", ignore_errors=True)
    r = _validate()
    assert r.returncode != 0, "expected non-zero exit on missing model"
    assert "overall=FAIL" in r.stdout


def test_validate_exit_nonzero_on_duplicate_predictions():
    """BD-08: duplicate prediction rows (non-unique event_id) → exit non-zero.
    We rewrite an existing prediction part file IN PLACE (duplicating its rows)
    so the streaming sink's ``_spark_metadata`` still references it and Spark
    reads the duplicated event_ids."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    _setup_pipeline()
    pred_dir = ROOT / "outputs" / "streaming" / "output" / "predictions"
    parts = sorted(pred_dir.glob("part-*.parquet"))
    assert parts, "no prediction part files to corrupt"
    # Rewrite the first part file with its rows doubled → duplicate event_ids.
    table = pq.read_table(parts[0])
    doubled = pa.concat_tables([table, table])
    pq.write_table(doubled, parts[0])
    r = _validate()
    assert r.returncode != 0, "expected non-zero exit on duplicate predictions"
    assert "overall=FAIL" in r.stdout


def test_validate_rejects_source_mismatch():
    """BD-08: validating as 'official' against fixture artifacts → exit non-zero
    (manifest source mismatch). Fixture artifacts cannot satisfy official
    validation."""
    _setup_pipeline()
    r = _validate(use_fixture="0")  # pretend official; artifacts are fixture
    assert r.returncode != 0, "expected non-zero exit on source mismatch"
    assert "overall=FAIL" in r.stdout
