"""Shared pytest configuration and fixtures.

* Forces DEMO + synthetic-fixture mode so tests never need the official dataset.
* Provides one session-scoped SparkSession (UI off) for unit tests. Unit tests
  never stop it; heavier end-to-end stages run in subprocesses (see
  ``test_integration``) so they cannot collide with the shared SparkContext.
"""
import os

os.environ.setdefault("NYC_TAXI_MODE", "DEMO")
os.environ.setdefault("NYC_TAXI_USE_FIXTURE", "1")

import pytest

from src import config


@pytest.fixture(scope="session")
def spark():
    """One SparkSession for the whole unit-test session (UI off, not stopped)."""
    config.configure_java()
    session = config.get_spark("NYC_Taxi_Tests", mode="DEMO", enable_ui=False)
    yield session
    # Deliberately do NOT stop: a single SparkContext per JVM must outlive all
    # unit tests. End-to-end stages that need to stop/restart Spark run in
    # subprocesses instead.


@pytest.fixture(autouse=True)
def _reset_paths(tmp_path, monkeypatch):
    """Redirect generated outputs to a tmp dir so tests never clobber the real
    outputs/ directory (config attributes are read at call time)."""
    for name in (
        "OUTPUTS_DIR", "CLEANED_DIR", "REPORTS_DIR", "ANALYSIS_DIR",
        "SPARK_EVENTS_DIR", "MODELS_DIR", "MODEL_PATH", "METRICS_PATH",
        "DATA_QUALITY_PATH", "DATASET_PROVENANCE_PATH", "VALIDATION_REPORT_PATH",
        "VALIDATION_REPORT_MD", "STREAMING_DIR", "EVENTS_DIR", "STAGING_DIR",
        "CHECKPOINT_DIR", "STREAM_OUTPUT_DIR", "STREAM_PROGRESS_PATH",
        "REPLAY_STATE_PATH", "MANIFEST_PATH",
    ):
        base = getattr(config, name)
        # keep the same relative name under tmp_path
        monkeypatch.setattr(config, name, tmp_path / base.name)
    # MODEL_PATH is a directory path used by PipelineModel.save
    monkeypatch.setattr(config, "MODEL_PATH", tmp_path / "trip_duration_model")
