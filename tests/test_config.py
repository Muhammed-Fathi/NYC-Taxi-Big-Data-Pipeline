"""Tests for src/config.py."""
import os

from src import config


def test_data_mode_default(monkeypatch):
    monkeypatch.delenv("NYC_TAXI_MODE", raising=False)
    assert config.data_mode() == "DEMO"


def test_data_mode_override(monkeypatch):
    monkeypatch.setenv("NYC_TAXI_MODE", "FULL")
    assert config.data_mode() == "FULL"


def test_use_fixture_env(monkeypatch):
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    assert config.use_fixture() is True
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    assert config.use_fixture() is False


def test_configure_java_returns_path():
    p = config.configure_java()
    # In the sandbox jdk4py provides Java 17; locally a system JAVA_HOME.
    assert p is None or os.path.isdir(p)


def test_datasets_three_months():
    assert set(config.DATASETS) == {"2024-01", "2024-02", "2024-03"}
    for m in config.DATASETS.values():
        assert m["url"].startswith("https://")
        assert m["filename"].endswith(".parquet")


def test_required_columns():
    assert "PULocationID" in config.REQUIRED_COLUMNS
    assert "tpep_pickup_datetime" in config.REQUIRED_COLUMNS
    assert "tpep_dropoff_datetime" in config.REQUIRED_COLUMNS


def test_month_parquet_path_fixture(monkeypatch):
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "1")
    p = config.month_parquet_path("2024-01")
    assert p.name.endswith("_fixture.parquet")
    assert p.parent == config.FIXTURE_DIR


def test_month_parquet_path_demo(monkeypatch):
    monkeypatch.setenv("NYC_TAXI_USE_FIXTURE", "0")
    monkeypatch.setenv("NYC_TAXI_MODE", "DEMO")
    p = config.month_parquet_path("2024-02")
    assert p.name.endswith("_demo.parquet")


def test_cleaning_thresholds_sane():
    assert config.MIN_TRIP_DURATION_MIN > 0
    assert config.MAX_TRIP_DURATION_MIN > config.MIN_TRIP_DURATION_MIN
    assert config.LOCATION_ID_MIN == 1
    assert config.LOCATION_ID_MAX == 263

def test_configure_spark_python_defaults(monkeypatch):
    import sys
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.delenv("PYSPARK_DRIVER_PYTHON", raising=False)
    config.configure_spark_python()
    assert os.environ["PYSPARK_PYTHON"] == sys.executable
    assert os.environ["PYSPARK_DRIVER_PYTHON"] == sys.executable


def test_configure_spark_python_preserves_explicit_overrides(monkeypatch):
    monkeypatch.setenv("PYSPARK_PYTHON", "/explicit/worker")
    monkeypatch.setenv("PYSPARK_DRIVER_PYTHON", "/explicit/driver")
    config.configure_spark_python()
    assert os.environ["PYSPARK_PYTHON"] == "/explicit/worker"
    assert os.environ["PYSPARK_DRIVER_PYTHON"] == "/explicit/driver"


def test_local_spark_workers_match_driver_without_overrides():
    import subprocess
    import sys

    env = os.environ.copy()
    env.pop("PYSPARK_PYTHON", None)
    env.pop("PYSPARK_DRIVER_PYTHON", None)
    code = """
import sys
from src import config
spark = config.get_spark("PythonWorkerRegression", enable_ui=False)
try:
    actual = spark.sparkContext.parallelize(range(2), 2).map(
        lambda _: tuple(__import__("sys").version_info[:2])).collect()
    assert actual == [tuple(sys.version_info[:2])] * 2, actual
finally:
    spark.stop()
"""
    result = subprocess.run([sys.executable, "-c", code], env=env,
                            cwd=config.PROJECT_ROOT, capture_output=True,
                            text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
