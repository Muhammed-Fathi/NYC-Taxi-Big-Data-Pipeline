"""Tests for the Airflow DAG — import, structure, dependencies, failure propagation.

Runs in the Airflow virtual environment (``.venv-airflow``) where ``airflow`` is
installed; skipped otherwise. Run with::

    .venv-airflow/bin/pytest tests/test_airflow_dag.py
"""
import importlib.util
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import patch

import pytest

airflow = pytest.importorskip("airflow")
from airflow.exceptions import AirflowException
from airflow.models.dagbag import DagBag

DAG_PATH = str(Path(__file__).resolve().parent.parent / "dags" / "nyc_taxi_pipeline.py")
DAGS_DIR = str(Path(__file__).resolve().parent.parent / "dags")

EXPECTED_TASKS = [
    "download_and_validate_data", "batch_processing", "train_and_evaluate_model",
    "replay_and_streaming_inference", "validate_outputs_and_generate_report",
]
EXPECTED_DEPS = {
    "download_and_validate_data": [],
    "batch_processing": ["download_and_validate_data"],
    "train_and_evaluate_model": ["batch_processing"],
    "replay_and_streaming_inference": ["train_and_evaluate_model"],
    "validate_outputs_and_generate_report": ["replay_and_streaming_inference"],
}


@pytest.fixture(scope="module")
def dagbag():
    db = DagBag(dag_folder=DAGS_DIR, include_examples=False)
    assert not db.import_errors, db.import_errors
    return db


def test_dag_imports_without_errors(dagbag):
    assert "nyc_taxi_pipeline" in dagbag.dags
    assert not dagbag.import_errors


def test_dag_task_ids(dagbag):
    dag = dagbag.dags["nyc_taxi_pipeline"]
    assert sorted(dag.task_ids) == sorted(EXPECTED_TASKS)


def test_dag_dependencies(dagbag):
    dag = dagbag.dags["nyc_taxi_pipeline"]
    for task_id, upstream in EXPECTED_DEPS.items():
        t = dag.get_task(task_id)
        assert sorted(t.upstream_task_ids) == sorted(upstream), task_id


def test_dag_schedule_and_safety(dagbag):
    dag = dagbag.dags["nyc_taxi_pipeline"]
    # BD-01: meaningful daily schedule (not None); manual trigger still works.
    assert dag.schedule_interval == "@daily"
    assert dag.max_active_runs == 1             # no overlapping runs
    assert dag.catchup is False
    for t in dag.tasks:
        assert t.retries == 2
        assert t.execution_timeout is not None


def _load_dag_module():
    spec = importlib.util.spec_from_file_location("nyc_taxi_dag_mod", DAG_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_failure_propagation_downstream(monkeypatch):
    """A failing Spark subprocess must raise the retryable AirflowException (so
    downstream tasks cannot proceed AND configured retries apply) — BD-01."""
    mod = _load_dag_module()

    def fake_fail(*args, **kwargs):
        return CompletedProcess(args=args[0] if args else [], returncode=1,
                                stdout="", stderr="boom")

    monkeypatch.setattr(mod.subprocess, "run", fake_fail)
    with pytest.raises(AirflowException):
        mod.task_download()


def test_subprocess_timeout_raises(monkeypatch):
    """A subprocess timeout must raise AirflowException (BD-01 bounded execution)."""
    mod = _load_dag_module()

    def fake_timeout(*args, **kwargs):
        raise mod.subprocess.TimeoutExpired(cmd=args[0], timeout=1)

    monkeypatch.setattr(mod.subprocess, "run", fake_timeout)
    with pytest.raises(AirflowException):
        mod.task_batch()


def test_success_returns_small_xcom(monkeypatch):
    """A successful task returns a small summary (not full stdout) so XCom stays
    small (BD-01)."""
    mod = _load_dag_module()

    def fake_ok(*args, **kwargs):
        return CompletedProcess(args=args[0] if args else [], returncode=0,
                                stdout="x" * 100000, stderr="")
    monkeypatch.setattr(mod.subprocess, "run", fake_ok)
    result = mod.task_download()
    assert len(result) < 100           # small summary, not 100KB of stdout
    assert "ok" in result
