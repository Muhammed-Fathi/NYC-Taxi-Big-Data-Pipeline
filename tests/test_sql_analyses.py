"""Tests for the Spark SQL business analyses on small deterministic fixtures."""
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType, DoubleType, IntegerType, StringType, StructField, StructType,
)

from src import batch_processing as bp
from src import config


TRIPS_SCHEMA = StructType([
    StructField("pickup_hour", IntegerType()),
    StructField("day_of_week", IntegerType()),
    StructField("day_of_week_name", StringType()),
    StructField("is_weekend", BooleanType()),
    StructField("PULocationID", IntegerType()),
    StructField("DOLocationID", IntegerType()),
    StructField("trip_duration_min", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("fare_amount", DoubleType()),
    StructField("trip_distance", DoubleType()),
    StructField("passenger_count", DoubleType()),
    StructField("payment_type", IntegerType()),
])


def _trips(spark):
    rows = [
        (12, 7, "Saturday", True, 1, 2, 30.0, 20.0, 15.0, 5.0, 2.0, 1),
        (12, 3, "Wednesday", False, 1, 3, 25.0, 18.0, 13.0, 4.0, 1.0, 2),
        (8, 3, "Wednesday", False, 2, 4, 40.0, 30.0, 22.0, 8.0, 3.0, 1),
    ]
    return spark.createDataFrame(rows, TRIPS_SCHEMA)


def _zones(spark):
    return spark.createDataFrame(
        [(1, "Zone A"), (2, "Zone B"), (3, "Zone C"), (4, "Zone D")],
        "LocationID INT, Zone STRING")


def test_run_sql_analyses_returns_all(spark):
    results = bp.run_sql_analyses(spark, _trips(spark), _zones(spark))
    assert len(results) == 9
    for name, df in results.items():
        assert df.count() >= 0  # all queries execute without error


def test_demand_by_hour_counts(spark):
    results = bp.run_sql_analyses(spark, _trips(spark), _zones(spark))
    rows = {r["pickup_hour"]: r["trip_count"] for r in results["01_demand_by_hour"].collect()}
    assert rows[12] == 2
    assert rows[8] == 1


def test_payment_distribution_sums_to_100(spark):
    results = bp.run_sql_analyses(spark, _trips(spark), _zones(spark))
    total = sum(float(r["percentage"])
                for r in results["07_payment_method_distribution"].collect())
    assert abs(total - 100.0) < 0.01


def test_busiest_pickup_location(spark):
    results = bp.run_sql_analyses(spark, _trips(spark), _zones(spark))
    top = results["02_busiest_pickup_locations"].first()
    assert top["PULocationID"] == 1
    assert top["trip_count"] == 2
    assert top["pickup_zone"] == "Zone A"


def test_analyses_persisted_to_parquet(spark):
    # run_sql_analyses writes parquet to config.ANALYSIS_DIR (tmp under autouse)
    bp.run_sql_analyses(spark, _trips(spark), _zones(spark))
    import os
    files = os.listdir(config.ANALYSIS_DIR) if os.path.isdir(config.ANALYSIS_DIR) else []
    assert any(f.startswith("0") for f in files)
