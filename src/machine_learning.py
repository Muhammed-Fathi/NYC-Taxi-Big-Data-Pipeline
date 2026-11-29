"""Task 3 — Machine learning with Spark ML.

Regression problem: **predict NYC taxi trip duration (minutes) before the trip
begins**, using only features available at booking time.

Pipeline
--------
1. Prepare ML data from the cleaned January data (``ml_eligible`` rows only),
   selecting pre-trip features + target. Post-trip columns are dropped to
   prevent data leakage.
2. Chronological split inside January: early records train, later records
   validate. February is the untouched final test set.
3. Train + evaluate three models: historical-mean baseline, Spark ML Linear
   Regression, Spark ML Random Forest.
4. Select the final model on January **validation** metrics only.
5. Evaluate the selected model on February (final test) and save the
   ``PipelineModel`` to ``models/trip_duration_model``.

The streaming stage reloads this exact artifact.
"""
from __future__ import annotations

import json
from typing import Any

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config

# Pre-trip features (available at booking) vs. analytical/post-trip features.
NUMERIC_FEATURES = ["pickup_hour", "day_of_week", "passenger_count"]
CATEGORICAL_FEATURES = ["PULocationID", "DOLocationID"]  # nominal → index + OHE
TARGET = "trip_duration_min"


# ---------------------------------------------------------------------------
# Data preparation
# ---------------------------------------------------------------------------
def prepare_ml_data(cleaned: DataFrame) -> DataFrame:
    """Select pre-trip features + target from a cleaned month DataFrame.

    Leakage prevention: only columns known before the trip begins are kept.
    ``DOLocationID`` is the *actual* drop-off location in the historical data;
    we document the assumption that it is used as a proxy for the *planned
    destination* a passenger supplies at booking time.
    """
    cols = [TARGET] + NUMERIC_FEATURES + CATEGORICAL_FEATURES
    return (
        cleaned
        .filter(F.col("ml_eligible"))
        .filter(F.col(TARGET).isNotNull())
        .filter(F.col("trip_distance").isNotNull())
        .select(*cols)
    )


def chronological_split(ml_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split January chronologically.

    * **Training:**   ``pickup_date <  2024-01-16``  (January 1–15)
    * **Validation:** ``pickup_date >= 2024-01-16``  (January 16–31)

    The boundary is exclusive on the train side (review finding BD-06): January
    16 is always in validation, January 15 always in training. ``pickup_date``
    is carried on the cleaned DataFrame (added by ``batch_processing.add_features``).
    """
    boundary = F.to_date(F.lit(config.TRAIN_SPLIT_DATE))
    train = ml_df.filter(F.col("pickup_date") < boundary)
    val = ml_df.filter(F.col("pickup_date") >= boundary)
    return train, val


# ---------------------------------------------------------------------------
# Pipelines
# ---------------------------------------------------------------------------
def _feature_stages() -> list:
    """Build the shared feature-engineering stages (indexer + OHE + assembler)."""
    stages: list = []
    encoded_cols: list[str] = list(NUMERIC_FEATURES)
    for c in CATEGORICAL_FEATURES:
        idx = StringIndexer(inputCol=c, outputCol=f"{c}_idx",
                            handleInvalid="keep")  # unseen categories -> bucket
        ohe = OneHotEncoder(inputCol=f"{c}_idx", outputCol=f"{c}_ohe")
        stages += [idx, ohe]
        encoded_cols.append(f"{c}_ohe")
    assembler = VectorAssembler(inputCols=encoded_cols, outputCol="features",
                                handleInvalid="keep")
    stages.append(assembler)
    return stages


def build_lr_pipeline() -> Pipeline:
    stages = _feature_stages() + [
        LinearRegression(featuresCol="features", labelCol=TARGET,
                         regParam=0.1, elasticNetParam=0.0)
    ]
    return Pipeline(stages=stages)


def build_rf_pipeline() -> Pipeline:
    stages = _feature_stages() + [
        RandomForestRegressor(featuresCol="features", labelCol=TARGET,
                              numTrees=30, maxDepth=6, seed=config.RANDOM_SEED)
    ]
    return Pipeline(stages=stages)


# ---------------------------------------------------------------------------
# Evaluation
# ---------------------------------------------------------------------------
def _eval(df: DataFrame, metric: str) -> float:
    return RegressionEvaluator(labelCol=TARGET, predictionCol="prediction",
                               metricName=metric).evaluate(df)


def evaluate_predictions(pred_df: DataFrame) -> dict[str, float]:
    return {
        "mae": float(_eval(pred_df, "mae")),
        "rmse": float(_eval(pred_df, "rmse")),
        "r2": float(_eval(pred_df, "r2")),
    }


def baseline_metrics(train: DataFrame, val: DataFrame) -> dict[str, Any]:
    """Historical-mean baseline: always predict the training mean duration."""
    mean_val = train.agg(F.mean(TARGET).alias("m")).collect()[0]["m"]
    pred = val.withColumn("prediction", F.lit(mean_val))
    metrics = evaluate_predictions(pred)
    metrics["model"] = "historical_mean_baseline"
    metrics["baseline_value"] = float(mean_val)
    return metrics


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def train_and_evaluate(mode: str | None = None) -> dict[str, Any]:
    config.ensure_dirs()
    spark = config.get_spark("NYC_Taxi_ML", mode=mode, enable_ui=True)
    try:
        # January cleaned → ML data → chronological split
        jan_clean = spark.read.parquet(
            str(config.CLEANED_DIR / f"{config.TRAIN_MONTH}_cleaned.parquet"))
        jan_ml = prepare_ml_data(jan_clean)
        train, val = chronological_split(jan_ml)

        counts = {"train": train.count(), "validation": val.count()}

        # February cleaned → final test ML data
        feb_clean = spark.read.parquet(
            str(config.CLEANED_DIR / f"{config.TEST_MONTH}_cleaned.parquet"))
        test = prepare_ml_data(feb_clean)
        counts["test"] = test.count()

        # --- baseline ---
        base_metrics = baseline_metrics(train, val)

        # --- Linear Regression ---
        lr_model = build_lr_pipeline().fit(train)
        lr_val = evaluate_predictions(lr_model.transform(val))
        lr_val["model"] = "linear_regression"

        # --- Random Forest ---
        rf_model = build_rf_pipeline().fit(train)
        rf_val = evaluate_predictions(rf_model.transform(val))
        rf_val["model"] = "random_forest"

        # --- selection on VALIDATION rmse only ---
        # The streaming stage requires a deployable Spark ML PipelineModel, so the
        # best PipelineModel (LR vs RF by validation RMSE) is always selected and
        # saved. If the historical-mean baseline had a lower validation RMSE, that
        # is reported honestly below as a limitation — the baseline is a constant,
        # not a deployable PipelineModel, so it cannot serve real-time inference.
        if lr_val["rmse"] <= rf_val["rmse"]:
            selected_model = lr_model
            selected_name = "linear_regression"
        else:
            selected_model = rf_model
            selected_name = "random_forest"
        baseline_beats_ml = base_metrics["rmse"] < min(lr_val["rmse"], rf_val["rmse"])

        # --- persist the selected PipelineModel + verify reload ---
        import shutil
        if config.MODEL_PATH.exists():
            shutil.rmtree(config.MODEL_PATH)
        selected_model.save(str(config.MODEL_PATH))
        reloaded = PipelineModel.load(str(config.MODEL_PATH))

        # --- final test evaluation (February) — only after selection ---
        test_metrics = evaluate_predictions(selected_model.transform(test))
        # Historical-mean baseline evaluated on the February test set too
        # (review finding BD-06), so the selected model is compared to the
        # baseline on the same final test data.
        mean_val = train.agg(F.mean(TARGET).alias("m")).collect()[0]["m"]
        baseline_test = evaluate_predictions(
            test.withColumn("prediction", F.lit(mean_val)))
        baseline_test["model"] = "historical_mean_baseline"
        baseline_test["baseline_value"] = float(mean_val)
        reload_metrics = evaluate_predictions(reloaded.transform(val.limit(200)))

        result = {
            "data_source": config.data_source_label(),
            "target": TARGET,
            "features": {
                "numeric": NUMERIC_FEATURES, "categorical": CATEGORICAL_FEATURES,
            },
            "chronological_split": {
                "train_split_date": config.TRAIN_SPLIT_DATE,
                "counts": counts,
            },
            "baseline_validation": base_metrics,
            "linear_regression_validation": lr_val,
            "random_forest_validation": rf_val,
            "selection_basis": "validation RMSE (January); February untouched until selection",
            "selected_model": selected_name,
            "baseline_outperformed_ml_on_validation": bool(baseline_beats_ml),
            "selection_note": (
                "The best Spark ML PipelineModel is deployed for streaming inference. "
                "If the historical-mean baseline had lower validation RMSE, this is "
                "reported honestly as a limitation; the baseline is a constant and not "
                "a deployable PipelineModel."
            ),
            "final_test_metrics_february": test_metrics,
            "baseline_test_metrics_february": baseline_test,
            "model_path": str(config.MODEL_PATH),
            "reload_verification": reload_metrics,
            "leakage_prevention": (
                "Only pre-trip features used; drop-off timestamp, actual duration, "
                "distance, fare, tip, tolls, total_amount excluded from features."
            ),
        }
        with open(config.METRICS_PATH, "w") as f:
            json.dump(result, f, indent=2, default=str)
        # Record this stage in the run manifest with a model fingerprint (R3-05).
        from src import manifest
        # Model fingerprint: list of stage UIDs + file count in the model dir.
        model_fingerprint = _model_fingerprint(selected_model)
        manifest.record_stage("ml", {
            "selected_model": selected_name,
            "model_path": str(config.MODEL_PATH),
            "model_fingerprint": model_fingerprint,
            "train_count": counts["train"],
            "validation_count": counts["validation"],
            "test_count": counts["test"],
            "test_rmse": test_metrics["rmse"],
            "test_r2": test_metrics["r2"],
        })
        print(f"[ml] selected model: {selected_name}")
        print(f"[ml] val RMSE: baseline={base_metrics['rmse']:.2f} "
              f"lr={lr_val['rmse']:.2f} rf={rf_val['rmse']:.2f}")
        print(f"[ml] test (Feb) RMSE: {test_metrics['rmse']:.2f}  "
              f"R2: {test_metrics['r2']:.3f}")
        print(f"[ml] model -> {config.MODEL_PATH}")
        print(f"[ml] metrics -> {config.METRICS_PATH}")
        return result
    finally:
        spark.stop()


def _model_fingerprint(model: PipelineModel) -> str:
    """A deterministic fingerprint of a PipelineModel (R3-05).

    Combines the stage class names + UIDs, so replacing the model with a
    different valid model (e.g., LR instead of RF, or a retrained model with
    different stages) produces a different fingerprint.
    """
    import hashlib
    parts = []
    for stage in model.stages:
        parts.append(f"{type(stage).__name__}:{stage.uid}")
    raw = "|".join(parts)
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def load_model(spark: SparkSession, path: str | None = None) -> PipelineModel:
    """Load the saved Spark ML PipelineModel."""
    return PipelineModel.load(str(path or config.MODEL_PATH))


if __name__ == "__main__":
    train_and_evaluate()
