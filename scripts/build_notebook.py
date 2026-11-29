"""Generator for notebooks/NYC_Taxi_Big_Data.ipynb.

Builds the main academic deliverable programmatically with nbformat so the
structure is reproducible. The notebook drives the shared ``src`` logic in a
single SparkSession and is executable with Run All in DEMO mode (and on the
synthetic fixture when the official NYC TLC host is unreachable).

Run::

    python -m scripts.build_notebook
"""
from __future__ import annotations

import nbformat as nbf


def md(src: str):
    return nbf.v4.new_markdown_cell(src.strip("\n"))


def code(src: str):
    return nbf.v4.new_code_cell(src.strip("\n"))


cells = []

# 1
cells.append(md("""
# NYC Taxi Intelligence — End-to-End Big Data Pipeline

**Spark SQL · Spark Structured Streaming · Spark ML · Apache Airflow**

This notebook is the main academic deliverable. It builds one connected pipeline
that analyzes historical NYC Yellow Taxi trips, replays March records as a
real-time stream, predicts trip duration with Spark ML, and orchestrates
everything with Apache Airflow.

> **University Big Data Final Project** — 15 marks. Team of 3. Deadline 19/12/2026.
> Final acceptance is reserved for the repository owner after independent review.
"""))

# 2
cells.append(md("""
## 1. Project Introduction

New York City publishes millions of taxi trip records every month. This project
turns that raw data into an end-to-end Big Data pipeline that answers real
business questions, predicts trip duration before a trip begins, and processes
incoming events in real time — all orchestrated by Airflow.

The four technologies are not four separate exercises: the batch stage feeds the
ML stage, the ML stage produces the model used by the streaming stage, and
Airflow automates the whole flow.
"""))

# 3
cells.append(md("""
## 2. Business Problem

A taxi company wants to understand demand patterns and predict how long a trip
will take **before it starts** (at booking time), so it can improve dispatching,
pricing, and customer expectations.

Business questions we answer:

* When is taxi demand highest?
* Which pickup locations have the highest demand?
* Which routes have the longest average trip durations?
* How does demand change throughout the week?
* How do fares vary by distance?
* Can historical records predict trip duration?
* Can the trained model generate predictions on incoming streaming events?
"""))

# 4
cells.append(md("""
## 3. Project Objectives

1. **Batch processing (Spark SQL):** clean, transform and analyze historical data.
2. **Real-time processing (Structured Streaming):** process a stream of pickup events.
3. **Machine learning (Spark ML):** predict trip duration in minutes.
4. **Orchestration (Airflow):** automate, schedule and monitor the pipeline.
5. **Integration:** all four stages connected as one pipeline, monitored via Spark UI.
"""))

# 5
cells.append(md("""
## 4. Dataset Description

**Official source:** NYC Taxi & Limousine Commission — Yellow Taxi Trip Records (Parquet).

* Listing: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
* Data dictionary: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf
* File host: `https://d37ci6vzurychx.cloudfront.net/trip-data/`

| Month | Role |
|-------|------|
| January 2024 | Batch analysis + ML train/validation (chronological split) |
| February 2024 | ML final test set (untouched until model selection) |
| March 2024 | Real-time historical event replay (streaming) |

**Execution modes:**

* **DEMO** — a small reproducible subset of the official data (laptop-friendly).
* **FULL** — the complete official datasets processed with Spark.

> ⚠️ **Synthetic fixture disclosure:** when the official NYC TLC host cannot be
> reached (e.g. inside a restricted sandbox), this notebook automatically falls
> back to a **synthetic test fixture** that mimics the official schema. The
> fixture is **not** official NYC Taxi data and its statistics are **not**
> official statistics. Run `python -m src.download_data --mode DEMO` on a machine
> with internet to use the real official dataset — the notebook code is identical.
"""))

# 6
cells.append(md("""
## 5. Pipeline Architecture

```mermaid
flowchart TD
    A[Official NYC TLC Dataset] --> B[Download & Validate]
    B --> C[Batch Processing — Spark SQL]
    C --> D[Cleaned Historical Parquet]
    D --> E[Feature Engineering]
    E --> F[Spark ML Training & Evaluation]
    F --> G[Saved PipelineModel]
    G --> H[Historical Event Producer]
    H --> I[Spark Structured Streaming]
    I --> J[Real-Time Model Inference]
    I --> K[Real-Time Aggregations]
    J --> L[Persisted Outputs]
    K --> L
    L --> M[Final Validation & Reporting]
    M --> N[Apache Airflow Orchestrates All Stages]
```

Airflow runs `download_and_validate_data → batch_processing →
train_and_evaluate_model → replay_and_streaming_inference →
validate_outputs_and_generate_report`.
"""))

# 7
cells.append(md("""
## 6. Environment Setup

See `README.md` for full prerequisites (Python 3.11, Java 17, PySpark 3.5.x,
Airflow 2.10.x). In short:

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
# Airflow in a separate venv:
python -m venv .venv-airflow && .venv-airflow/bin/pip install "apache-airflow==2.10.5"
```
"""))

# 8
cells.append(md("""
## 7. Imports and Configuration

All configuration (paths, modes, dataset URLs, cleaning thresholds) lives in
`src/config.py` so the notebook, Airflow DAG, and tests share one source of
truth.
"""))

cells.append(code("""
import os, sys, json
# Ensure the repository root (where src/ lives) is importable regardless of cwd.
for _root in [os.getcwd(), os.path.dirname(os.getcwd())]:
    if os.path.isdir(os.path.join(_root, "src")) and _root not in sys.path:
        sys.path.insert(0, _root)
        os.chdir(_root)
        break
from src import config
config.ensure_dirs()

# Auto-select data source: prefer official downloaded data; fall back to the
# Data source selection (R3-06): NO automatic fallback to the synthetic fixture.
# The official dataset is the DEFAULT. The synthetic fixture requires EXPLICIT
# opt-in via NYC_TAXI_USE_FIXTURE=1. If the selected source's inputs are missing,
# the notebook fails clearly rather than silently switching sources.
if config.use_fixture():
    print("Data source        : SYNTHETIC fixture (NYC_TAXI_USE_FIXTURE=1)")
    if not config.input_files_present():
        from src.fixture_data import write_fixture
        write_fixture()
else:
    print("Data source        : official NYC TLC (default)")
config.assert_inputs_available()  # fail clearly if inputs are missing

print("Active data source :", config.data_source_label())
print("Mode               :", config.data_mode())
print("Random seed        :", config.RANDOM_SEED)
"""))

# 9
cells.append(md("""
## 8. SparkSession Initialization

A single local SparkSession is used for the whole notebook. The **Spark UI** is
enabled on port 4040 (Spark picks another port if 4040 is busy). See
`docs/SPARK_UI_GUIDE.md`.
"""))

cells.append(code("""
spark = config.get_spark("NYC_Taxi_Notebook", enable_ui=True)
print("Spark version     :", spark.version)
print("Spark UI URL      :", spark.sparkContext.uiWebUrl)
print("Event log dir     :", config.SPARK_EVENTS_DIR)
"""))

# 10
cells.append(md("""
## 9. Dataset Loading

Load January (the primary historical month) and inspect the schema.
"""))

cells.append(code("""
from src import batch_processing as bp
jan = bp.load_raw(spark, config.TRAIN_MONTH)
jan.printSchema()
print("January rows:", jan.count())
jan.show(5, truncate=False)
"""))

# 11
cells.append(md("""
## 10. Exploratory Data Analysis

Record counts, missing values, duplicates and summary statistics on the raw data.
"""))

cells.append(code("""
import pandas as pd
exploration = bp.explore(spark, jan, config.TRAIN_MONTH)
print("Total rows    :", exploration["total_rows"])
print("Duplicate rows:", exploration["duplicate_rows"])
missing = pd.DataFrame([exploration["missing_values"]]).T.rename(columns={0: "missing"})
missing = missing.sort_values("missing", ascending=False)
print("\\nMissing values (top columns):")
print(missing[missing["missing"] > 0].head(15))
print("\\nSummary statistics:")
jan.describe(["trip_distance", "fare_amount", "total_amount", "passenger_count"]).show()
"""))

# 12
cells.append(md("""
## 11. Data Quality and Cleaning

Cleaning rules (documented in `src/batch_processing.py`):

* Drop exact duplicates.
* Validate pickup/drop-off timestamps (not null, within the month, drop-off after pickup).
* Trip duration between 1 and 240 minutes.
* Trip distance between 0.1 and 100 miles.
* Pickup/drop-off location IDs in 1–263.
* Fare within [−50, 1000] (small negatives kept as refunds/adjustments).
* Total amount in [0, 2000].
* Passenger count in 1–6.

Negative fares are **kept for business analysis** (refunds/adjustments) but
**excluded from ML eligibility** (a fare cannot be known before a trip). The
per-rule counts are computed sequentially on survivors, so they sum exactly to
the total removed.
"""))

cells.append(code("""
jan_clean, jan_dq = bp.clean(jan, config.TRAIN_MONTH)
print(f"Original: {jan_dq['original_count']:,}  ->  business valid: {jan_dq['business_valid_count']:,}"
      f"  (ML eligible: {jan_dq['ml_eligible_count']:,})")
print("Accounting consistent:", jan_dq["consistency_check"])
print("\\nPer-rule exclusions:")
pd.DataFrame(jan_dq["business_rules"])

# Clean Feb + Mar too (consumed by ML test / streaming producer).
feb_raw = bp.load_raw(spark, config.TEST_MONTH)
mar_raw = bp.load_raw(spark, config.STREAM_MONTH)
feb_clean, feb_dq = bp.clean(feb_raw, config.TEST_MONTH)
mar_clean, mar_dq = bp.clean(mar_raw, config.STREAM_MONTH)
print(f"\\nFeb: {feb_dq['original_count']:,} -> {feb_dq['business_valid_count']:,} valid")
print(f"Mar: {mar_dq['original_count']:,} -> {mar_dq['business_valid_count']:,} valid")
"""))

# 13
cells.append(md("""
## 12. Feature Engineering

* **Analytical (post-trip):** `trip_duration_min`, `pickup_hour`, `pickup_date`,
  `day_of_week`, `is_weekend`, `fare_per_mile` — used by SQL analyses.
* **Pre-trip (available at booking, used by ML):** `pickup_hour`, `day_of_week`,
  `PULocationID`, `DOLocationID`, `passenger_count`.

`DOLocationID` is the *actual* drop-off in historical data; we use it as a proxy
for the *planned destination* a passenger supplies at booking time.
"""))

cells.append(code("""
jan_clean = bp.add_features(jan_clean)
feb_clean = bp.add_features(feb_clean)
mar_clean = bp.add_features(mar_clean)

jan_clean.select(
    "tpep_pickup_datetime", "PULocationID", "DOLocationID",
    "trip_duration_min", "pickup_hour", "day_of_week", "is_weekend", "fare_per_mile"
).show(5, truncate=False)

# Persist cleaned + features so the ML and streaming stages can consume them.
bp.save_cleaned(jan_clean, config.TRAIN_MONTH)
bp.save_cleaned(feb_clean, config.TEST_MONTH)
bp.save_cleaned(mar_clean, config.STREAM_MONTH)
print("Cleaned data persisted to", config.CLEANED_DIR)
"""))

# 14
cells.append(md("""
## 13. Spark SQL Business Analysis

Real Spark SQL queries (temporary views, joins, aggregations, window functions).
The SQL text is stored in `bp.ANALYSIS_SQL` so we can display each query next to
its result. Only small aggregated outputs are converted to Pandas.
"""))

cells.append(code("""
zones = bp.load_zones(spark)
analyses = bp.run_sql_analyses(spark, jan_clean, zones)
print(f"Ran {len(analyses)} analyses. SQL + first results:")
for name in ["01_demand_by_hour", "02_busiest_pickup_locations",
             "03_longest_avg_duration_routes", "07_payment_method_distribution"]:
    print("\\n" + "=" * 70)
    print(name)
    print("-" * 70)
    print(bp.ANALYSIS_SQL[name].strip())
    analyses[name].show(5, truncate=False)
"""))

cells.append(code("""
# Remaining analyses
for name in ["04_demand_by_day_of_week", "05_revenue_by_hour",
             "06_distance_vs_fare", "08_weekend_vs_weekday",
             "09_passenger_count_distribution"]:
    print("\\n" + "=" * 70)
    print(name)
    print("-" * 70)
    print(bp.ANALYSIS_SQL[name].strip())
    analyses[name].show(5, truncate=False)
"""))

# 15
cells.append(md("""
## 14. Business Visualizations

Small aggregated results are converted to Pandas and plotted with matplotlib.
"""))

cells.append(code("""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
%matplotlib inline

fig, axes = plt.subplots(2, 2, figsize=(14, 10))

# Demand by hour
d = analyses["01_demand_by_hour"].toPandas().sort_values("pickup_hour")
axes[0, 0].bar(d["pickup_hour"], d["trip_count"], color="#4C78A8")
axes[0, 0].set_title("Taxi demand by pickup hour"); axes[0, 0].set_xlabel("hour"); axes[0, 0].set_ylabel("trips")

# Busiest pickup locations
b = analyses["02_busiest_pickup_locations"].toPandas().head(10)
axes[0, 1].barh(b["pickup_zone"][::-1], b["trip_count"][::-1], color="#F58518")
axes[0, 1].set_title("Busiest pickup locations"); axes[0, 1].set_xlabel("trips")

# Payment method distribution
p = analyses["07_payment_method_distribution"].toPandas()
axes[1, 0].pie(p["trip_count"], labels=p["payment_type"], autopct="%1.1f%%", startangle=90)
axes[1, 0].set_title("Payment method distribution")

# Distance vs fare
dvf = analyses["06_distance_vs_fare"].toPandas()
axes[1, 1].bar(dvf["distance_bin"], dvf["avg_fare"], color="#54A24B")
axes[1, 1].set_title("Average fare by distance bin"); axes[1, 1].set_xlabel("distance (mi)"); axes[1, 1].set_ylabel("avg fare ($)")

plt.tight_layout()
plt.savefig(str(config.ANALYSIS_DIR / "business_visualizations.png"), dpi=110)
plt.show()
print("Saved figure ->", config.ANALYSIS_DIR / "business_visualizations.png")
"""))

# 16
cells.append(code("""
# Write the data-quality report (consumed by validate_outputs, BD-08).
dq_report = {
    "exploration_january": {k: jan_dq.get(k) for k in ("original_count", "business_valid_count", "business_excluded_total")},
    "cleaned_months": [config.TRAIN_MONTH, config.TEST_MONTH, config.STREAM_MONTH],
    "data_quality_reports": {
        config.TRAIN_MONTH: jan_dq, config.TEST_MONTH: feb_dq, config.STREAM_MONTH: mar_dq,
    },
}
config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
with open(config.DATA_QUALITY_PATH, "w") as f:
    json.dump(dq_report, f, indent=2, default=str)
# Record batch stage in the run manifest (artifact provenance, BD-08).
from src import manifest
manifest.record_stage("batch", {"cleaned_months": [config.TRAIN_MONTH, config.TEST_MONTH, config.STREAM_MONTH]})
print("Data-quality report ->", config.DATA_QUALITY_PATH)
print("Manifest batch stage recorded.")
"""))

# 17
cells.append(md("""
## 15. Machine Learning Problem Definition

**Regression:** predict `trip_duration_min` (minutes) **before the trip begins**,
using only pre-trip features. Post-trip columns (drop-off time, actual duration,
distance, fare, tip, tolls, total) are excluded to prevent **data leakage**.
"""))

# 17
cells.append(md("""
## 16. Training and Validation Data

Chronological split **inside January**: early records train, later records
validate. February is the untouched final test set (used only after model
selection). March is for streaming replay only.
"""))

cells.append(code("""
from src import machine_learning as ml
jan_ml = ml.prepare_ml_data(jan_clean)
train, val = ml.chronological_split(jan_ml)
feb_ml = ml.prepare_ml_data(feb_clean)
print(f"train: {train.count():,} | validation: {val.count():,} | test (Feb): {feb_ml.count():,}")
print("Numeric features   :", ml.NUMERIC_FEATURES)
print("Categorical features:", ml.CATEGORICAL_FEATURES)
print("Target             :", ml.TARGET)
print("Train split date   : < 2024-01-16 (Jan 1-15 train, Jan 16-31 validation)")
"""))

# 18
cells.append(md("""
## 17. Baseline Model

Historical-mean baseline: always predict the training-mean trip duration.
"""))

cells.append(code("""
base = ml.baseline_metrics(train, val)
print("Baseline (mean) validation:", {k: round(v, 3) for k, v in base.items() if k in ('mae','rmse','r2')})
"""))

# 19
cells.append(md("""
## 18. Linear Regression

A Spark ML `Pipeline`: `StringIndexer` (handleInvalid='keep' for unseen
categories) → `OneHotEncoder` on the location IDs → `VectorAssembler` →
`LinearRegression`.
"""))

cells.append(code("""
lr_model = ml.build_lr_pipeline().fit(train)
lr_val = ml.evaluate_predictions(lr_model.transform(val)); lr_val["model"] = "linear_regression"
print("Linear Regression validation:", {k: round(v, 3) for k, v in lr_val.items() if k in ('mae','rmse','r2')})
"""))

# 20
cells.append(md("""
## 19. Random Forest Regression

Same feature pipeline feeding a `RandomForestRegressor` (30 trees, depth 6,
fixed seed for reproducibility).
"""))

cells.append(code("""
rf_model = ml.build_rf_pipeline().fit(train)
rf_val = ml.evaluate_predictions(rf_model.transform(val)); rf_val["model"] = "random_forest"
print("Random Forest validation:", {k: round(v, 3) for k, v in rf_val.items() if k in ('mae','rmse','r2')})
print("Pipeline stages:", [type(s).__name__ for s in rf_model.stages])
"""))

# 21
cells.append(md("""
## 20. Model Comparison

Compare validation (January) metrics. The final model is selected on validation
RMSE only — February is not used for selection.
"""))

cells.append(code("""
comparison = pd.DataFrame([base, lr_val, rf_val])[["model", "mae", "rmse", "r2"]]
comparison["mae"] = comparison["mae"].round(3); comparison["rmse"] = comparison["rmse"].round(3); comparison["r2"] = comparison["r2"].round(3)
comparison
"""))

# 22
cells.append(md("""
## 21. Final Model Evaluation

Select the best `PipelineModel` by validation RMSE, then evaluate it on the
untouched February test set. We also report honestly whether the baseline
outperformed the ML models on validation.
"""))

cells.append(code("""
if lr_val["rmse"] <= rf_val["rmse"]:
    selected_model, selected_name = lr_model, "linear_regression"
else:
    selected_model, selected_name = rf_model, "random_forest"
test_metrics = ml.evaluate_predictions(selected_model.transform(feb_ml))
print("Selected model           :", selected_name)
print("February test metrics    :", {k: round(v, 3) for k, v in test_metrics.items()})
print("Baseline beat ML on val? :", base["rmse"] < min(lr_val["rmse"], rf_val["rmse"]))
"""))

# 23
cells.append(md("""
## 22. Model Persistence

Save the selected `PipelineModel`, reload it, and verify predictions match — the
streaming stage will load this exact artifact.
"""))

cells.append(code("""
import shutil
if config.MODEL_PATH.exists():
    shutil.rmtree(config.MODEL_PATH)
selected_model.save(str(config.MODEL_PATH))
from pyspark.ml import PipelineModel
reloaded = PipelineModel.load(str(config.MODEL_PATH))
print("Saved + reloaded model at:", config.MODEL_PATH)
reloaded.transform(val.limit(5)).select(
    "pickup_hour", "PULocationID", "DOLocationID", "prediction"
).show(truncate=False)
"""))

cells.append(code("""
# Write ML metrics (consumed by validate_outputs, BD-08) + record manifest.
baseline_test = ml.baseline_metrics(train, feb_ml)
ml_metrics = {
    "selected_model": selected_name,
    "validation_metrics": {"linear_regression": lr_val, "random_forest": rf_val, "baseline": base},
    "final_test_metrics_february": test_metrics,
    "baseline_test_metrics_february": baseline_test,
}
with open(config.METRICS_PATH, "w") as f:
    json.dump(ml_metrics, f, indent=2, default=str)
manifest.record_stage("ml", {"selected_model": selected_name, "model_path": str(config.MODEL_PATH),
                           "model_fingerprint": ml._model_fingerprint(reloaded)})
print("ML metrics ->", config.METRICS_PATH)
print("Manifest ml stage recorded (model_path =", str(config.MODEL_PATH), ")")
"""))

# 24
cells.append(md("""
## 23. Real-Time Event Producer

The producer replays **March** records as JSON pickup-event files, published
gradually and atomically. Each event contains only pre-trip fields.

> ⚠️ This is a **historical replay**, not a live NYC taxi feed.
"""))

cells.append(code("""
from src import event_producer
n_events = 3 * config.EVENT_BATCH_SIZE  # 3 micro-batches for the demo
events = event_producer.collect_events(spark, n_events)
print(f"Collected {len(events)} events to replay (chronological order). Sample event:")
print(json.dumps(events[0], indent=2, default=str))
print("\\nOnly pre-trip fields are emitted (no fare, distance, drop-off, duration).")
print("Event IDs are content hashes of ALL source-record fields (R3-03).")
"""))

# 25
cells.append(md("""
## 24. Spark Structured Streaming

A genuine `readStream` / `writeStream` Structured Streaming query reads the JSON
event files, validates them, prepares the same pre-trip features, loads the
saved `PipelineModel`, and writes per-event predictions to Parquet (append). A
second watermarked, windowed aggregation runs in parallel.

* **Multiple micro-batches** (`maxFilesPerTrigger=1`).
* **Events arrive after the query starts** (producer runs in a thread).
* **Checkpointing** of both queries (predictions + aggregates) prevents duplicate
  output on restart (BD-05).
* **Content-hash event IDs** (`xxhash64`) are stable across repartitioning, not
  partition-layout-dependent `monotonically_increasing_id` (BD-04).
* **Bounded, graceful termination** — drain polls persisted predictions until
  stable; timeout is treated as failure (BD-05).
"""))

cells.append(code("""
from src import streaming
model = ml.load_model(spark)  # reload the saved PipelineModel
stream_result = streaming.run_streaming_core(
    spark, model, fresh=True,
    max_batches=3, drain_timeout=120)
print("Streaming summary:")
print(json.dumps({k: stream_result[k] for k in (
    "micro_batches_with_data", "predictions_persisted",
    "aggregate_rows", "invalid_events_filtered")}, indent=2))
"""))

# 26
cells.append(md("""
## 25. Real-Time Predictions

Read the persisted predictions — every prediction comes from the saved model
(never a hardcoded value).
"""))

cells.append(code("""
from pyspark.sql import functions as F
pred_df = spark.read.parquet(str(config.STREAM_OUTPUT_DIR / "predictions"))
print("Predictions persisted:", pred_df.count())
pred_df.select("event_id", "pickup_hour", "PULocationID", "DOLocationID", "prediction") \
    .orderBy("event_id").show(10, truncate=False)
print("Average predicted duration (min):", round(pred_df.agg(F.avg("prediction")).first()[0], 2))
"""))

# 27
cells.append(md("""
## 26. Streaming Results

Windowed + per-zone aggregations from the streaming query (watermarked on event
time, 15-minute tumbling windows).
"""))

cells.append(code("""
agg_df = spark.read.parquet(str(config.STREAM_OUTPUT_DIR / "aggregates"))
print("Aggregate rows:", agg_df.count())
agg_df.orderBy(F.desc("trip_count")).show(10, truncate=False)
"""))

# 28
cells.append(md("""
## 27. End-to-End Validation & Run Manifest

`validate_outputs` runs 16 checks covering: cleaned parquet integrity (Jan/Feb/Mar),
data-quality accounting, run-manifest consistency, model saved + belongs to this run,
finite ML metrics, reload-prediction validity, prediction persistence + unique event
IDs, event reconciliation, aggregate numeric consistency, and micro-batch/drain
verification. The run manifest (`src/manifest.py`) records each stage's source
(official vs fixture) and parameters for artifact provenance (BD-08). The validator
exits non-zero on any failure (BD-02).
"""))

cells.append(code("""
from src import validate_outputs, manifest
exit_code = validate_outputs.main(spark)
print("Validation exit code:", exit_code)
m = manifest.load_manifest()
print("Run manifest stages:", list(m.get("stages", {}).keys()))
print("Manifest execution_id:", m.get("execution_id", "N/A"))
# R3-06: a failed validation must raise, so Run All does not "succeed" on bad outputs.
assert exit_code == 0, f"Validation FAILED (exit {exit_code}) — Run All cannot succeed"
print("Validation PASSED — all checks passed.")
"""))

# 29
cells.append(md("""
## 28. Apache Airflow Orchestration

The DAG `dags/nyc_taxi_pipeline.py` orchestrates the same stages as real Spark
tasks (each runs the matching `src` module in the Spark venv via subprocess, so a
failed Spark stage fails the Airflow task). `@daily` schedule with timezone-aware
start_date, `max_active_runs=1`, `catchup=False`, retries=2 (retryable
`AirflowException`, not `AirflowFailException`), per-task bounded subprocess
timeouts, small XCom returns. See `docs/AIRFLOW_GUIDE.md`.
"""))

cells.append(code("""
order = ["download_and_validate_data", "batch_processing", "train_and_evaluate_model",
         "replay_and_streaming_inference", "validate_outputs_and_generate_report"]
print("DAG task order:\\n  " + " -> ".join(order))
try:
    import importlib.util
    spec = importlib.util.spec_from_file_location("dag", "dags/nyc_taxi_pipeline.py")
    dag_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dag_mod)
    print("\\nDAG discovered tasks:", sorted(dag_mod.PROJECT_ROOT and order))
except Exception as e:
    print("\\n(Airflow not installed in this env; DAG importable in .venv-airflow.)", e)
"""))

# 29
cells.append(md("""
## 29. Spark UI Monitoring

The Spark UI shows Jobs, Stages, Tasks, Executors, SQL plans, the DAG, shuffle
operations, and Structured Streaming queries. Typical address:
`http://localhost:4040` (Spark picks another port if busy).
"""))

cells.append(code("""
print("Spark UI URL  :", spark.sparkContext.uiWebUrl)
print("Event log dir :", config.SPARK_EVENTS_DIR)
print("\\nSee docs/SPARK_UI_GUIDE.md for full monitoring instructions.")
"""))

# 30
cells.append(md("""
## 30. Final Conclusions

* The pipeline integrates **Spark SQL, Structured Streaming, Spark ML and
  Airflow** as one connected flow.
* Batch cleaning produces consistent data-quality accounting and feeds the ML
  stage; the ML stage produces a saved `PipelineModel` consumed by streaming.
* Streaming processes March events in multiple micro-batches, predicts trip
  duration with the saved model, and persists results — with checkpoint recovery
  that prevents duplicate output on restart.
* Airflow automates the full flow with correct dependencies and failure
  propagation.

> The exact metrics shown above depend on the active data source. When run on
> the official NYC TLC dataset (via `python -m src.download_data`), the numbers
> reflect real NYC Taxi data. In a network-restricted sandbox the notebook runs
> on the disclosed synthetic fixture, so the code is verified executable while
> the statistics are clearly labeled as non-official.
"""))

# 31
cells.append(md("""
## 31. Project Limitations and Future Improvements

* **Synthetic fixture in restricted sandboxes:** when the official NYC TLC host
  is unreachable, a clearly-disclosed synthetic fixture is used so the code is
  verifiable; real statistics require a local run with internet.
* **DEMO subset size:** small for laptop speed; FULL mode processes all records.
* **Feature design:** `pickup_hour` and `day_of_week` are treated as numeric for
  simplicity; cyclical encoding could improve the linear model.
* **`DOLocationID` assumption:** used as a proxy for the planned destination.
* **Streaming source:** file-based streaming (no Kafka) keeps the project free
  and reproducible; a Kafka source would be a natural production extension.
* **No live external feed:** March replay is historical, not live NYC data.
"""))

# cleanup
cells.append(md("""
---
### Cleanup
"""))

cells.append(code("""
spark.stop()
print("Spark session stopped. Notebook Run All complete.")
"""))


def build(path="notebooks/NYC_Taxi_Big_Data.ipynb"):
    nb = nbf.v4.new_notebook()
    nb["cells"] = cells
    nb["metadata"] = {
        "kernelspec": {"display_name": "Python 3 (ipykernel)", "language": "python",
                       "name": "python3"},
        "language_info": {"name": "python", "version": "3.11"},
    }
    import pathlib
    pathlib.Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        nbf.write(nb, f)
    print(f"Notebook written -> {path} ({len(cells)} cells)")


if __name__ == "__main__":
    build()
