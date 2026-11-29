"""Tests for src/machine_learning.py — leakage prevention, split, models, persistence."""
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, IntegerType, StructField, StructType,
)

from src import machine_learning as ml
from src import config


def _cleaned(spark, n=40, seed=0):
    """A small cleaned-like DataFrame with all official + feature columns."""
    import random
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        day = (i % 28) + 1
        pu = rng.randint(1, 5)
        do = rng.randint(1, 5)
        dur = 5.0 + abs(pu - do) * 2.0 + rng.uniform(-2, 2)
        rows.append((
            i, 2, float(rng.randint(1, 3)), float(rng.randint(1, 6)),  # id, vendor, rate, pax
            float(dur), pu, do, 1, float(dur * 3), 18.0, 12.0, 4.0,
            date(2024, 1, day), True, float(pu), float(do),
            i % 24, (i % 7) + 1,   # pickup_hour, day_of_week (pre-trip features)
        ))
    schema = StructType([
        StructField("_id", IntegerType()),
        StructField("VendorID", IntegerType()),
        StructField("RatecodeID", DoubleType()),
        StructField("passenger_count", DoubleType()),
        StructField("trip_duration_min", DoubleType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("pickup_date", DateType()),
        StructField("ml_eligible", BooleanType()),
        StructField("pu_d", DoubleType()),   # junk to prove leakage cols are dropped
        StructField("do_d", DoubleType()),
        StructField("pickup_hour", IntegerType()),
        StructField("day_of_week", IntegerType()),
    ])
    return spark.createDataFrame(rows, schema)


def test_prepare_ml_data_prevents_leakage(spark):
    df = _cleaned(spark)
    prepared = ml.prepare_ml_data(df)
    cols = set(prepared.columns)
    expected = {ml.TARGET, *ml.NUMERIC_FEATURES, *ml.CATEGORICAL_FEATURES}
    assert cols == expected
    # post-trip / leakage columns must NOT be present
    for leak in ("fare_amount", "tip_amount", "trip_distance", "total_amount",
                 "tpep_dropoff_datetime", "RatecodeID"):
        assert leak not in cols


def test_chronological_split(spark):
    df = _cleaned(spark)
    train, val = ml.chronological_split(ml.prepare_ml_data(df))
    assert train.count() > 0 and val.count() > 0
    # No validation row date <= split date
    assert train.filter(F.col("pickup_date") > F.lit(config.TRAIN_SPLIT_DATE)).count() == 0


def test_rf_pipeline_handles_unseen_categories(spark):
    df = _cleaned(spark, n=60)
    prepared = ml.prepare_ml_data(df)
    train, _ = ml.chronological_split(prepared)
    model = ml.build_rf_pipeline().fit(train)
    # build a row with an unseen location id (floats avoid strict int->double)
    test_row = spark.createDataFrame(
        [(1.0, 12, 2, 2.0, 300, 300)], "trip_duration_min DOUBLE, pickup_hour INT, "
        "day_of_week INT, passenger_count DOUBLE, PULocationID INT, DOLocationID INT")
    pred = model.transform(test_row)
    assert "prediction" in pred.columns
    assert pred.first()["prediction"] is not None


def test_evaluate_predictions(spark):
    pred = spark.createDataFrame(
        [(10.0, 12.0), (20.0, 18.0), (5.0, 6.0)],
        "trip_duration_min DOUBLE, prediction DOUBLE")
    m = ml.evaluate_predictions(pred)
    for k in ("mae", "rmse", "r2"):
        assert isinstance(m[k], float) and m[k] == m[k]  # finite (not NaN)


def test_model_save_load_consistency(spark):
    df = _cleaned(spark, n=80)
    prepared = ml.prepare_ml_data(df)
    train, _ = ml.chronological_split(prepared)
    model = ml.build_rf_pipeline().fit(train)
    import shutil
    if config.MODEL_PATH.exists():
        shutil.rmtree(config.MODEL_PATH)
    model.save(str(config.MODEL_PATH))
    from pyspark.ml import PipelineModel
    reloaded = PipelineModel.load(str(config.MODEL_PATH))
    # Compare predictions on the same cached, id-tagged frame so order is stable.
    train_id = train.withColumn("rid", F.monotonically_increasing_id()).cache()
    p_orig = model.transform(train_id).select("rid", "prediction")
    p_new = reloaded.transform(train_id).select("rid", "prediction")
    diffs = p_orig.join(p_new, "rid") \
        .filter(F.abs(p_orig["prediction"] - p_new["prediction"]) > 1e-6).count()
    assert diffs == 0
