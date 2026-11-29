"""Environment tests — Java, Spark, and dependency availability."""
import subprocess
import sys

import pytest


def test_java_available():
    from src import config
    java_home = config.configure_java()
    assert java_home, "No JAVA_HOME and jdk4py not available"
    java_bin = f"{java_home}/bin/java"
    r = subprocess.run([java_bin, "-version"], capture_output=True, text=True)
    assert r.returncode == 0
    assert "17" in (r.stderr + r.stdout)  # Java 17


def test_spark_session_runs_sql(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
    df.createOrReplaceTempView("t")
    row = spark.sql("SELECT COUNT(*) AS c, SUM(id) AS s FROM t").first()
    assert row["c"] == 2 and row["s"] == 3


def test_key_dependencies_importable():
    import pyspark, pyarrow, pandas, matplotlib
    assert pyspark.__version__.startswith("3.5")
    assert pyarrow.__version__
    assert pandas.__version__
    assert matplotlib.__version__


def test_pip_check_clean():
    # `pip check` must report no broken requirements in the active environment.
    r = subprocess.run([sys.executable, "-m", "pip", "check"], capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
