"""Tests for src/batch_processing.py — cleaning accounting + feature engineering."""
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType, TimestampType,
)

from src import batch_processing as bp
from src import config


SCHEMA = StructType([
    StructField("VendorID", IntegerType()),
    StructField("tpep_pickup_datetime", TimestampType()),
    StructField("tpep_dropoff_datetime", TimestampType()),
    StructField("passenger_count", DoubleType()),
    StructField("trip_distance", DoubleType()),
    StructField("RatecodeID", DoubleType()),
    StructField("store_and_fwd_flag", StringType()),
    StructField("PULocationID", IntegerType()),
    StructField("DOLocationID", IntegerType()),
    StructField("payment_type", IntegerType()),
    StructField("fare_amount", DoubleType()),
    StructField("extra", DoubleType()),
    StructField("mta_tax", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("tolls_amount", DoubleType()),
    StructField("improvement_surcharge", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("congestion_surcharge", DoubleType()),
    StructField("Airport_fee", DoubleType()),
])


def _row(pu_dt, do_dt, dist, pu, do, passengers, fare, total,
         ratecode=1.0, payment=1):
    # Spark's test session uses UTC. Naive Python datetimes otherwise use the
    # host timezone when serialized into TimestampType (e.g. Cairo UTC+2).
    pu_dt = pu_dt.replace(tzinfo=timezone.utc)
    do_dt = do_dt.replace(tzinfo=timezone.utc)
    return (
        2, pu_dt, do_dt, float(passengers), float(dist), float(ratecode), "N",
        pu, do, payment, float(fare), 0.0, 0.5, 0.0, 0.0, 0.3, float(total), 0.0, 0.0,
    )


def _sample_df(spark):
    # 2024-01-13 is a Saturday (Spark dayofweek == 7, weekend True)
    valid = _row(datetime(2024, 1, 13, 12, 0), datetime(2024, 1, 13, 12, 30),
                 5.0, 1, 2, 2, 15.0, 20.0)
    dup = valid  # exact duplicate
    bad_dur = _row(datetime(2024, 1, 10, 12, 0), datetime(2024, 1, 10, 12, 0, 30),
                   5.0, 1, 2, 2, 15.0, 20.0)            # 0.5 min duration
    bad_dist = _row(datetime(2024, 1, 10, 12, 0), datetime(2024, 1, 10, 12, 30),
                    -5.0, 1, 2, 2, 15.0, 20.0)          # negative distance
    bad_loc = _row(datetime(2024, 1, 10, 12, 0), datetime(2024, 1, 10, 12, 30),
                   5.0, 999, 2, 2, 15.0, 20.0)          # invalid location
    bad_pax = _row(datetime(2024, 1, 10, 12, 0), datetime(2024, 1, 10, 12, 30),
                   5.0, 1, 2, 0, 15.0, 20.0)            # invalid passenger count
    # negative fare (refund) but total >= 0 → business-valid, ML-ineligible
    neg_fare = _row(datetime(2024, 1, 10, 12, 0), datetime(2024, 1, 10, 12, 30),
                    5.0, 1, 2, 2, -5.0, 1.0)
    return spark.createDataFrame(
        [valid, dup, bad_dur, bad_dist, bad_loc, bad_pax, neg_fare], SCHEMA)


def test_cleaning_accounting_is_consistent(spark):
    df = _sample_df(spark)
    cleaned, report = bp.clean(df, "2024-01")
    assert report["consistency_check"] is True
    # original(7) - excluded == business_valid
    assert report["original_count"] - report["business_excluded_total"] == report["business_valid_count"]
    # the exact duplicate + 4 invalid rows removed = 5 excluded
    assert report["business_excluded_total"] == 5
    assert report["business_valid_count"] == 2  # valid + neg_fare


def test_negative_fare_business_valid_but_ml_ineligible(spark):
    df = _sample_df(spark)
    cleaned, report = bp.clean(df, "2024-01")
    # neg_fare row is business-valid (kept) but excluded from ML eligibility
    assert report["ml_eligible_count"] == 1      # only the valid row
    assert report["business_valid_count"] == 2   # valid + neg_fare
    assert report["ml_excluded_from_business_valid"] == 1


def test_each_rule_recorded(spark):
    df = _sample_df(spark)
    _, report = bp.clean(df, "2024-01")
    rules = {r["rule"]: r["excluded"] for r in report["business_rules"]}
    assert rules["duplicate_rows"] == 1
    assert rules["implausible_trip_duration"] == 1
    assert rules["invalid_trip_distance"] == 1
    assert rules["invalid_location_ids"] == 1
    assert rules["invalid_passenger_count"] == 1


def test_features_added(spark):
    df = _sample_df(spark)
    cleaned, _ = bp.clean(df, "2024-01")
    feats = bp.add_features(cleaned)
    # 2024-01-13 is a Saturday → day_of_week 7, weekend True
    sat = feats.filter("fare_amount = 15.0").first()
    assert sat["pickup_hour"] == 12
    assert sat["day_of_week"] == 7
    assert sat["is_weekend"] is True
    assert sat["fare_per_mile"] == 15.0 / 5.0
    assert "trip_duration_min" in feats.columns
