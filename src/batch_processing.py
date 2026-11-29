"""Task 1 — Batch processing with Spark SQL.

Loads the official Yellow Taxi data, explores it, cleans it with documented
rules and a consistent data-quality accounting, engineers analytical and
pre-trip ML features, and runs the Spark SQL business analyses.

The notebook and the Airflow DAG both call :func:`run_batch` so the business
logic is never duplicated.
"""
from __future__ import annotations

import json
from datetime import date
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from src import config


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def load_raw(spark: SparkSession, month_key: str) -> DataFrame:
    """Load one month of Yellow Taxi data (raw / demo / fixture)."""
    config.assert_inputs_available()
    path = config.month_parquet_path(month_key)
    if not path.exists():
        # assert_inputs_available already gave a clear message; defensive fallback.
        config.assert_inputs_available()
    df = spark.read.parquet(str(path))
    # Normalise nullable numeric columns that the official schema stores as floats.
    return df


def load_zones(spark: SparkSession) -> DataFrame:
    """Load the taxi-zone lookup as a DataFrame."""
    path = config.zones_path()
    if not path.exists():
        raise FileNotFoundError(f"Taxi zone lookup not found at {path}.")
    return (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(str(path))
    )


# ---------------------------------------------------------------------------
# Exploration
# ---------------------------------------------------------------------------
def explore(spark: SparkSession, df: DataFrame, month_key: str) -> dict[str, Any]:
    """Return a dictionary of exploration facts (schema, counts, missing, etc.)."""
    total = df.count()
    schema_fields = [
        {"name": f.name, "type": f.dataType.simpleString(),
         "description": config.YELLOW_SCHEMA_DESCRIPTION.get(f.name, "")}
        for f in df.schema.fields
    ]
    missing = df.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns
    ]).collect()[0].asDict()
    dup_count = total - df.dropDuplicates().count()
    summary = df.describe(["trip_distance", "fare_amount", "total_amount",
                           "passenger_count"]).toPandas().to_dict()
    sample = df.limit(5).toPandas().to_dict(orient="records")
    return {
        "month": month_key,
        "total_rows": total,
        "schema": schema_fields,
        "missing_values": missing,
        "duplicate_rows": dup_count,
        "summary": summary,
        "sample_rows": sample,
    }


# ---------------------------------------------------------------------------
# Cleaning — documented rules + consistent accounting
# ---------------------------------------------------------------------------
def _month_bounds(month_key: str) -> tuple[date, date]:
    y, m = (int(x) for x in month_key.split("-"))
    start = date(y, m, 1)
    end = date(y + (1 if m == 12 else 0), (m % 12) + 1, 1)
    return start, end


def clean(df: DataFrame, month_key: str) -> tuple[DataFrame, dict[str, Any]]:
    """Clean a Yellow Taxi DataFrame.

    Returns ``(cleaned_df, report)`` where ``cleaned_df`` contains only
    business-valid rows plus an ``ml_eligible`` flag (the ML stage filters on
    it). The report has an internally consistent accounting: the per-rule
    ``excluded`` counts are computed sequentially on survivors and therefore
    sum exactly to the total removed.
    """
    start, end = _month_bounds(month_key)
    original = df.count()

    # Pre-compute the duration column once (used by several rules).
    base = df.withColumn(
        "trip_duration_min",
        (F.unix_timestamp("tpep_dropoff_datetime") -
         F.unix_timestamp("tpep_pickup_datetime")) / 60.0,
    )

    # Each rule: (name, violation_mask). Rules are applied sequentially to
    # survivors; incremental exclusions are counted.
    def _ts_invalid() -> "Column":  # type: ignore[name-defined]
        return (
            F.col("tpep_pickup_datetime").isNull()
            | F.col("tpep_dropoff_datetime").isNull()
            | (F.col("tpep_pickup_datetime") < F.lit(start))
            | (F.col("tpep_pickup_datetime") >= F.lit(end))
            | (F.col("tpep_dropoff_datetime") >= F.lit(end).cast("timestamp") +
               F.expr("INTERVAL 1 DAY"))
            | (F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime"))
        )

    rules: list[tuple[str, Any]] = [
        ("duplicate_rows", None),  # handled via dropDuplicates below
        ("invalid_timestamps_or_order", _ts_invalid()),
        ("implausible_trip_duration",
         (F.col("trip_duration_min") < config.MIN_TRIP_DURATION_MIN)
         | (F.col("trip_duration_min") > config.MAX_TRIP_DURATION_MIN)),
        ("invalid_trip_distance",
         (F.col("trip_distance") < config.MIN_TRIP_DISTANCE)
         | (F.col("trip_distance") > config.MAX_TRIP_DISTANCE)),
        ("invalid_location_ids",
         (F.col("PULocationID") < config.LOCATION_ID_MIN)
         | (F.col("PULocationID") > config.LOCATION_ID_MAX)
         | (F.col("DOLocationID") < config.LOCATION_ID_MIN)
         | (F.col("DOLocationID") > config.LOCATION_ID_MAX)),
        ("extreme_or_corrupt_fare",
         (F.col("fare_amount") < config.MIN_FARE_AMOUNT)
         | (F.col("fare_amount") > config.MAX_FARE_AMOUNT)),
        ("invalid_total_amount",
         (F.col("total_amount") < 0) | (F.col("total_amount") > config.MAX_TOTAL_AMOUNT)),
        ("invalid_passenger_count",
         F.col("passenger_count").isNull()
         | (F.col("passenger_count") < config.MIN_PASSENGERS)
         | (F.col("passenger_count") > config.MAX_PASSENGERS)),
    ]

    # Missing-value snapshot on the original data (before cleaning).
    missing_row = base.select([
        F.sum(F.col(c).isNull().cast("int")).alias(c) for c in base.columns
    ]).collect()[0].asDict()
    missing = {c: int(missing_row[c]) for c in base.columns}

    work = base
    accounting: list[dict[str, Any]] = []

    # 1) duplicates (exact)
    before = work.count()
    work = work.dropDuplicates()
    dup_excl = before - work.count()
    accounting.append({"rule": "duplicate_rows", "excluded": int(dup_excl)})

    # remaining rules
    for name, mask in rules[1:]:
        if mask is None:
            continue
        before = work.count()
        work = work.filter(~mask)
        excl = before - work.count()
        accounting.append({"rule": name, "excluded": int(excl)})

    business_excluded = sum(r["excluded"] for r in accounting)
    business_valid = work.count()

    # ML-eligibility flag on business-valid rows.
    # Negative fares (refunds/adjustments) are KEPT for business analysis but
    # EXCLUDED for ML (a fare cannot be known before a trip). Other pre-trip
    # constraints are also applied here.
    work = work.withColumn(
        "ml_eligible",
        (
            (F.col("fare_amount") >= 0)
            & F.col("passenger_count").isNotNull()
            & (F.col("RatecodeID").isNull() | F.col("RatecodeID").isin(list(config.VALID_RATECODEIDS)))
            & F.col("payment_type").isin(list(config.VALID_PAYMENT_TYPES))
            & (F.col("PULocationID") != F.col("DOLocationID"))
        ).cast("boolean"),
    )
    ml_eligible_count = work.filter(F.col("ml_eligible")).count()
    ml_excluded = business_valid - ml_eligible_count

    report = {
        "month": month_key,
        "data_source": config.data_source_label(),
        "original_count": int(original),
        "business_rules": accounting,
        "business_excluded_total": int(business_excluded),
        "business_valid_count": int(business_valid),
        "ml_eligible_count": int(ml_eligible_count),
        "ml_excluded_from_business_valid": int(ml_excluded),
        "missing_values_before_cleaning": missing,
        "thresholds": {
            "trip_distance": [config.MIN_TRIP_DISTANCE, config.MAX_TRIP_DISTANCE],
            "trip_duration_min": [config.MIN_TRIP_DURATION_MIN, config.MAX_TRIP_DURATION_MIN],
            "passenger_count": [config.MIN_PASSENGERS, config.MAX_PASSENGERS],
            "fare_amount": [config.MIN_FARE_AMOUNT, config.MAX_FARE_AMOUNT],
            "total_amount": [0, config.MAX_TOTAL_AMOUNT],
            "location_id": [config.LOCATION_ID_MIN, config.LOCATION_ID_MAX],
        },
        "consistency_check": int(original) - int(business_excluded) == int(business_valid),
    }
    return work, report


# ---------------------------------------------------------------------------
# Feature engineering
# ---------------------------------------------------------------------------
def add_features(df: DataFrame) -> DataFrame:
    """Add analytical + pre-trip features.

    Analytical features (post-trip, derived from completed-trip columns) are
    used by the SQL analyses. Pre-trip features (available before a trip
    begins) are used by the ML model and are flagged in comments.
    """
    out = (
        df
        # --- analytical (post-trip) features ---
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime"))  # 1=Sun..7=Sat
        .withColumn("day_of_week_name", F.date_format("tpep_pickup_datetime", "EEEE"))
        .withColumn("month", F.month("tpep_pickup_datetime"))
        .withColumn("is_weekend", F.dayofweek("tpep_pickup_datetime").isin([1, 7]).cast("boolean"))
        .withColumn("fare_per_mile",
                    F.when(F.col("trip_distance") > 0,
                           F.col("fare_amount") / F.col("trip_distance"))
                     .otherwise(F.lit(None)).cast(DoubleType()))
        # trip_duration_min already added during cleaning (analytical = ML target)
    )
    return out


# ---------------------------------------------------------------------------
# Spark SQL business analyses
# ---------------------------------------------------------------------------
ANALYSIS_SQL: dict[str, str] = {
    "01_demand_by_hour": """
        SELECT pickup_hour, COUNT(*) AS trip_count
        FROM trips
        GROUP BY pickup_hour
        ORDER BY pickup_hour
    """,
    "02_busiest_pickup_locations": """
        SELECT t.PULocationID, z.Zone AS pickup_zone, COUNT(*) AS trip_count
        FROM trips t LEFT JOIN zones z ON t.PULocationID = z.LocationID
        GROUP BY t.PULocationID, z.Zone
        ORDER BY trip_count DESC
        LIMIT 10
    """,
    "03_longest_avg_duration_routes": f"""
        SELECT t.PULocationID, pz.Zone AS pickup_zone,
               t.DOLocationID, dz.Zone AS dropoff_zone,
               ROUND(AVG(t.trip_duration_min), 2) AS avg_duration_min,
               COUNT(*) AS trip_count
        FROM trips t
        LEFT JOIN zones pz ON t.PULocationID = pz.LocationID
        LEFT JOIN zones dz ON t.DOLocationID = dz.LocationID
        GROUP BY t.PULocationID, pz.Zone, t.DOLocationID, dz.Zone
        HAVING COUNT(*) >= {config.ROUTE_MIN_RECORDS}
        ORDER BY avg_duration_min DESC
        LIMIT 10
    """,
    "04_demand_by_day_of_week": """
        SELECT day_of_week, day_of_week_name, COUNT(*) AS trip_count
        FROM trips
        GROUP BY day_of_week, day_of_week_name
        ORDER BY day_of_week
    """,
    "05_revenue_by_hour": """
        SELECT pickup_hour,
               ROUND(SUM(total_amount), 2) AS total_revenue,
               ROUND(AVG(total_amount), 2) AS avg_revenue_per_trip,
               COUNT(*) AS trip_count
        FROM trips
        GROUP BY pickup_hour
        ORDER BY pickup_hour
    """,
    "06_distance_vs_fare": """
        SELECT
          CASE
            WHEN trip_distance < 1 THEN '0-1'
            WHEN trip_distance < 3 THEN '1-3'
            WHEN trip_distance < 5 THEN '3-5'
            WHEN trip_distance < 10 THEN '5-10'
            WHEN trip_distance < 20 THEN '10-20'
            ELSE '20+'
          END AS distance_bin,
          ROUND(AVG(fare_amount), 2) AS avg_fare,
          ROUND(AVG(trip_distance), 2) AS avg_distance,
          COUNT(*) AS trip_count
        FROM trips
        WHERE trip_distance > 0 AND fare_amount >= 0
        GROUP BY distance_bin
        ORDER BY avg_distance
    """,
    "07_payment_method_distribution": """
        SELECT payment_type,
               COUNT(*) AS trip_count,
               ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS percentage
        FROM trips
        GROUP BY payment_type
        ORDER BY trip_count DESC
    """,
    "08_weekend_vs_weekday": """
        SELECT is_weekend, COUNT(*) AS trip_count,
               ROUND(AVG(trip_duration_min), 2) AS avg_duration_min
        FROM trips
        GROUP BY is_weekend
        ORDER BY is_weekend
    """,
    "09_passenger_count_distribution": """
        SELECT passenger_count, COUNT(*) AS trip_count
        FROM trips
        WHERE passenger_count IS NOT NULL
        GROUP BY passenger_count
        ORDER BY passenger_count
    """,
}


def run_sql_analyses(spark: SparkSession, cleaned: DataFrame,
                     zones: DataFrame) -> dict[str, DataFrame]:
    """Run the 7+ business analyses with real Spark SQL.

    ``cleaned`` is the business-valid January DataFrame (with features).
    Results are returned as DataFrames and also persisted to parquet. The SQL
    text lives in :data:`ANALYSIS_SQL` so the notebook can display each query.
    """
    config.ANALYSIS_DIR.mkdir(parents=True, exist_ok=True)
    cleaned.createOrReplaceTempView("trips")
    zones.createOrReplaceTempView("zones")

    results: dict[str, DataFrame] = {}
    for name, sql in ANALYSIS_SQL.items():
        res = spark.sql(sql)
        results[name] = res
        out_path = config.ANALYSIS_DIR / f"{name}.parquet"
        res.write.mode("overwrite").parquet(str(out_path))
    return results


def save_cleaned(df: DataFrame, month_key: str) -> str:
    """Persist a cleaned month to parquet and return the path."""
    path = config.CLEANED_DIR / f"{month_key}_cleaned.parquet"
    df.write.mode("overwrite").parquet(str(path))
    return str(path)


def run_batch(mode: str | None = None) -> dict[str, Any]:
    """Run the full batch stage for Jan/Feb/Mar and the SQL analyses on Jan.

    Returns a summary dictionary. Used by the notebook and the Airflow DAG.
    """
    config.ensure_dirs()
    spark = config.get_spark("NYC_Taxi_Batch", mode=mode, enable_ui=True)
    try:
        zones = load_zones(spark)

        summaries: dict[str, Any] = {}
        dq_reports: dict[str, Any] = {}
        cleaned_paths: dict[str, str] = {}

        # January: primary historical month + SQL analyses.
        jan_raw = load_raw(spark, config.TRAIN_MONTH)
        jan_explore = explore(spark, jan_raw, config.TRAIN_MONTH)
        jan_clean, jan_dq = clean(jan_raw, config.TRAIN_MONTH)
        jan_clean = add_features(jan_clean)
        cleaned_paths[config.TRAIN_MONTH] = save_cleaned(jan_clean, config.TRAIN_MONTH)
        dq_reports[config.TRAIN_MONTH] = jan_dq

        analyses = run_sql_analyses(spark, jan_clean, zones)
        analysis_preview = {
            name: df.limit(10).toPandas().to_dict(orient="records")
            for name, df in analyses.items()
        }

        # February + March: clean + persist (consumed by ML test / streaming).
        for month_key in (config.TEST_MONTH, config.STREAM_MONTH):
            raw = load_raw(spark, month_key)
            cleaned, dq = clean(raw, month_key)
            cleaned = add_features(cleaned)
            cleaned_paths[month_key] = save_cleaned(cleaned, month_key)
            dq_reports[month_key] = dq

        report = {
            "data_source": config.data_source_label(),
            "mode": config.data_mode(),
            "exploration_january": {k: jan_explore[k] for k in
                                    ("total_rows", "duplicate_rows", "missing_values")},
            "cleaned_paths": cleaned_paths,
            "data_quality_reports": dq_reports,
            "analysis_count": len(analyses),
            "analysis_preview": analysis_preview,
        }
        with open(config.DATA_QUALITY_PATH, "w") as f:
            json.dump(report, f, indent=2, default=str)
        # Initialize a new run manifest for this execution (R3-05) and record
        # the batch stage with an input fingerprint.
        from src import manifest
        input_fp = {m: dq_reports[m].get("original_count", 0)
                    for m in (config.TRAIN_MONTH, config.TEST_MONTH, config.STREAM_MONTH)}
        manifest.new_execution(input_fingerprint=input_fp)
        manifest.record_stage("batch", {
            "cleaned_months": list(cleaned_paths.keys()),
            "jan_original": jan_dq["original_count"],
            "jan_valid": jan_dq["business_valid_count"],
            "jan_ml_eligible": jan_dq.get("ml_eligible_count", 0),
            "feb_valid": dq_reports[config.TEST_MONTH]["business_valid_count"],
            "mar_valid": dq_reports[config.STREAM_MONTH]["business_valid_count"],
            "analysis_count": len(analyses),
        })
        print(f"[batch] cleaned -> {config.CLEANED_DIR}")
        print(f"[batch] analyses -> {config.ANALYSIS_DIR} ({len(analyses)} analyses)")
        print(f"[batch] report -> {config.DATA_QUALITY_PATH}")
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    run_batch()
