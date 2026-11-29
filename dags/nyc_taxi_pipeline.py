"""Apache Airflow DAG — NYC Taxi Intelligence pipeline.

Orchestrates the four pipeline stages as real Spark tasks (each runs the
matching ``src`` module in the Spark virtual environment via subprocess, so a
failed Spark stage fails the Airflow task). No expensive processing happens at
DAG import time.

Dependency order::

    download_and_validate_data
        -> batch_processing
            -> train_and_evaluate_model
                -> replay_and_streaming_inference
                    -> validate_outputs_and_generate_report

Scheduling (review finding BD-01)
---------------------------------
* ``schedule="@daily"`` with ``catchup=False`` — a meaningful, reproducible
  schedule that re-runs the fixed historical dataset as a demonstration. Manual
  triggering is still available (the "Trigger DAG" button).
* ``max_active_runs=1`` prevents overlapping runs (idempotent overwrite of
  artifacts + run manifest).
* Timezone-aware ``start_date`` (UTC).
* Retries: ``retries=2``. Subprocess failures raise the retryable
  ``AirflowException`` (NOT ``AirflowFailException``), so configured retries
  apply to transient failures; only a definitive validation failure (non-zero
  exit from ``validate_outputs``) exhausts retries and fails the task.
* Each subprocess is bounded by a per-task timeout.

Configuration (environment variables)
-------------------------------------
* ``NYC_TAXI_SPARK_PYTHON``  – path to the Spark venv python (default
  ``<repo>/.venv/bin/python``).
* ``NYC_TAXI_MODE``          – DEMO (default) or FULL.
* ``NYC_TAXI_USE_FIXTURE``   – 1 to use the synthetic test fixture instead of
  downloading official data (sandbox / CI). When set, the download task runs
  ``src.fixture_data`` instead of ``src.download_data``.
* ``NYC_TAXI_STREAM_BATCHES`` – producer batches for the streaming task.
"""
from __future__ import annotations

import os
import subprocess
from datetime import timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

try:
    import pendulum
    START_DATE = pendulum.datetime(2024, 1, 1, tz="UTC")
except Exception:  # pragma: no cover - pendulum always present with Airflow
    from datetime import datetime, timezone
    START_DATE = datetime(2024, 1, 1, tzinfo=timezone.utc)

# ---------------------------------------------------------------------------
# Paths / config (resolved at import time, but NO Spark work runs here)
# ---------------------------------------------------------------------------
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SPARK_PYTHON = str(PROJECT_ROOT / ".venv" / "bin" / "python")

MODE = os.environ.get("NYC_TAXI_MODE", "DEMO").upper()
USE_FIXTURE = os.environ.get("NYC_TAXI_USE_FIXTURE", "0") in {"1", "true", "True"}
STREAM_BATCHES = os.environ.get("NYC_TAXI_STREAM_BATCHES", "8")
STREAM_DRAIN_TIMEOUT = os.environ.get("NYC_TAXI_STREAM_DRAIN_TIMEOUT", "120")

# Per-task subprocess timeouts (seconds), bounded execution (BD-01).
TASK_TIMEOUTS = {
    "download_and_validate_data": 20 * 60,
    "batch_processing": 30 * 60,
    "train_and_evaluate_model": 30 * 60,
    "replay_and_streaming_inference": 20 * 60,
    "validate_outputs_and_generate_report": 10 * 60,
}


def _spark_python() -> str:
    return os.environ.get("NYC_TAXI_SPARK_PYTHON", DEFAULT_SPARK_PYTHON)


def _run_spark_module(module_args: list[str], task_name: str) -> str:
    """Run a src module in the Spark venv; fail the task on non-zero exit.

    Uses the retryable ``AirflowException`` (not ``AirflowFailException``) so the
    configured ``retries`` apply to transient subprocess failures (BD-01). The
    subprocess is bounded by ``TASK_TIMEOUTS``. Only a short summary is returned
    (XCom stays small); a tail of the output is logged for debugging.
    """
    cmd = [_spark_python()] + module_args
    env = os.environ.copy()
    env.setdefault("NYC_TAXI_MODE", MODE)
    if USE_FIXTURE:
        env["NYC_TAXI_USE_FIXTURE"] = "1"
    timeout = TASK_TIMEOUTS.get(task_name, 20 * 60)
    try:
        proc = subprocess.run(
            cmd, cwd=str(PROJECT_ROOT), env=env,
            capture_output=True, text=True, timeout=timeout,
        )
    except subprocess.TimeoutExpired as e:
        raise AirflowException(
            f"{task_name} exceeded subprocess timeout {timeout}s") from e
    # Log a trimmed tail (NOT returned → keeps XCom small, BD-01).
    tail = ((proc.stdout or "")[-3000:] + "\n--- stderr ---\n" + (proc.stderr or "")[-3000:])
    print(f"[{task_name}] command: {' '.join(cmd)}")
    print(f"[{task_name}] returncode: {proc.returncode}")
    print(tail)
    if proc.returncode != 0:
        raise AirflowException(
            f"{task_name} failed (exit {proc.returncode}). See task logs.")
    # Return a SMALL summary so XCom does not hold the full Spark output.
    return f"{task_name}: ok (exit 0)"


# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------
def task_download(**_):
    if USE_FIXTURE:
        return _run_spark_module(["-m", "src.fixture_data"], "download_and_validate_data")
    return _run_spark_module(
        ["-m", "src.download_data", "--mode", MODE], "download_and_validate_data")


def task_batch(**_):
    return _run_spark_module(["-m", "src.batch_processing"], "batch_processing")


def task_train(**_):
    return _run_spark_module(["-m", "src.machine_learning"], "train_and_evaluate_model")


def task_stream(**_):
    return _run_spark_module(
        ["-m", "src.streaming", "--max-batches", STREAM_BATCHES,
         "--drain-timeout", STREAM_DRAIN_TIMEOUT],
        "replay_and_streaming_inference")


def task_validate(**_):
    return _run_spark_module(["-m", "src.validate_outputs"],
                             "validate_outputs_and_generate_report")


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
default_args = {
    "owner": "nyc-taxi-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "depends_on_past": False,
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    description="NYC Taxi Intelligence — end-to-end Spark + Airflow pipeline",
    default_args=default_args,
    schedule="@daily",          # reproducible daily schedule; manual trigger still works
    start_date=START_DATE,      # timezone-aware (UTC)
    catchup=False,
    max_active_runs=1,          # prevent overlapping runs (idempotent overwrite)
    tags=["spark", "streaming", "ml", "airflow", "nyc-taxi"],
    doc_md=__doc__,
) as dag:

    t_download = PythonOperator(
        task_id="download_and_validate_data",
        python_callable=task_download,
        execution_timeout=timedelta(minutes=20),
    )
    t_batch = PythonOperator(
        task_id="batch_processing",
        python_callable=task_batch,
        execution_timeout=timedelta(minutes=30),
    )
    t_train = PythonOperator(
        task_id="train_and_evaluate_model",
        python_callable=task_train,
        execution_timeout=timedelta(minutes=30),
    )
    t_stream = PythonOperator(
        task_id="replay_and_streaming_inference",
        python_callable=task_stream,
        execution_timeout=timedelta(minutes=20),
    )
    t_validate = PythonOperator(
        task_id="validate_outputs_and_generate_report",
        python_callable=task_validate,
        execution_timeout=timedelta(minutes=10),
    )

    t_download >> t_batch >> t_train >> t_stream >> t_validate

# expose for Airflow DAG discovery
dag_object = dag
