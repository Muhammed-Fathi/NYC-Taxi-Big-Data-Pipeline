# Requirements Traceability Matrix

Maps every PDF requirement and grading criterion to implementation files, notebook
sections, tests, verification evidence, and current acceptance status.

Status legend: ✅ IMPLEMENTED+VERIFIED · 🔶 IMPLEMENTED, VERIFIED ON FIXTURE · 🟦
PENDING_INDEPENDENT_REVIEW · ⛔ BLOCKED

## Grading criteria (15 marks)

| Criterion (marks) | Implementation | Notebook section | Tests | Evidence | Status |
|---|---|---|---|---|---|
| Batch — Spark SQL (3) | `src/batch_processing.py`, `src/download_data.py` | §9–§14 | `test_batch_cleaning.py`, `test_sql_analyses.py`, `test_dataset.py` | `outputs/reports/data_quality_report.json`, `outputs/analysis/*.parquet` | ✅ |
| Real-time — Structured Streaming (3) | `src/streaming.py`, `src/event_producer.py` | §23–§26 | `test_streaming.py`, `test_integration.py` | `outputs/reports/streaming_progress.json`, `outputs/streaming/output/predictions` | ✅ |
| Machine learning — Spark ML (3) | `src/machine_learning.py` | §15–§22 | `test_machine_learning.py` | `outputs/reports/ml_metrics.json`, `models/trip_duration_model` | ✅ |
| Orchestration — Airflow (3) | `dags/nyc_taxi_pipeline.py` | §27 | `test_airflow_dag.py` | actual scheduler: scheduled + manual runs (5/5 each) | ✅ |
| Integration & code quality (3) | `src/config.py` (shared), `src/validate_outputs.py`, `src/manifest.py` | all | `test_integration.py`, `test_notebook.py`, `test_regression_bd.py`, `test_regression_r3.py`, `test_validation_exit.py` | `outputs/reports/validation_report.json` PASS 18/18 | ✅ |

> The five technical criteria have been verified on official DEMO data in
> WSL2. See [local execution evidence](LOCAL_OFFICIAL_VERIFICATION_20261129.md).
> This is engineering verification, not an assigned academic grade.

## PDF requirements

| Requirement | Where | Status |
|---|---|---|
| One connected pipeline (4 technologies) | `src/*`, DAG chains all stages | ✅ |
| Each team uses a different dataset | NYC Yellow Taxi 2024 (owner confirms uniqueness) | 🟦 |
| All members participate in every component | `docs/DISCUSSION_GUIDE.md` | 🟦 |
| Spark UI monitoring | `docs/SPARK_UI_GUIDE.md`, notebook §28 | ✅ |
| Git repo + README | `README.md`, repo | ✅ |
| Team size 3 / 15 marks / deadline 19/12/2026 | `docs/PROJECT_PLAN.md` | 🟦 |

## Task 1 — Batch (Spark SQL)

| Requirement | File/Section | Test | Status |
|---|---|---|---|
| SparkSession, schema, counts, missing, duplicates, summary | `batch_processing.explore`, §10 | `test_batch_cleaning` | ✅ |
| Cleaning: missing, timestamps, durations, distances, locations, fares, duplicates | `batch_processing.clean`, §11 | `test_batch_cleaning` | ✅ |
| Negative-fare investigation (refunds kept for business, excluded from ML) | `clean` `ml_eligible` flag | `test_negative_fare_business_valid_but_ml_ineligible` | ✅ |
| Data-quality report with consistent accounting | `clean` report, `data_quality_report.json` | `test_cleaning_accounting_is_consistent` | ✅ |
| Feature engineering (duration, hour, dow, date, month, weekend, fare/mile) | `batch_processing.add_features`, §12 | `test_features_added` | ✅ |
| Persist cleaned Parquet | `save_cleaned` | `test_integration` | ✅ |
| ≥7 Spark SQL analyses (actual SQL, views, joins, windows) | `ANALYSIS_SQL` + `run_sql_analyses`, §13 | `test_sql_analyses` | ✅ |
| Min record-count threshold for routes | `ROUTE_MIN_RECORDS` | `test_sql_analyses` | ✅ |
| Visualizations (Spark computes, Pandas plots) | §14 | — | ✅ |
| DEMO + FULL modes | `config.data_mode`, `download_data` | `test_config` | ✅ |

## Task 2 — Streaming

| Requirement | File/Section | Test | Status |
|---|---|---|---|
| readStream/writeStream | `streaming.start_queries`, §24 | `test_integration` | ✅ |
| Event producer (atomic, configurable, bounded, stable IDs, pre-trip only) | `event_producer`, §23 | `test_streaming` | ✅ |
| Explicit schema, input validation, invalid-event handling | `build_event_schema`, `prepare_streaming_df` | `test_streaming` | ✅ |
| Multiple micro-batches | `maxFilesPerTrigger=1` | `test_integration` | ✅ |
| Events arrive after query start | producer thread | `test_integration` | ✅ |
| Load saved PipelineModel, real-time predictions | `load_model`, §25 | `test_integration` | ✅ |
| Windowed aggregations + watermarking | `q_agg` | `test_integration` | ✅ |
| Checkpoint recovery / no duplicate output | resume logic | `test_integration` (verified manually) | ✅ |
| Bounded graceful termination (Run All/Airflow/test safe) | `_drain_wait` | `test_integration` | ✅ |
| Historical replay disclosure | docstrings, notebook | — | ✅ |

## Task 3 — ML

| Requirement | File/Section | Test | Status |
|---|---|---|---|
| Target = trip duration (min), from timestamps, validated | `prepare_ml_data` | `test_machine_learning` | ✅ |
| Pre-trip features only; leakage prevention | `prepare_ml_data`, `NUMERIC/CATEGORICAL_FEATURES` | `test_prepare_ml_data_prevents_leakage` | ✅ |
| DOLocationID as planned-destination proxy (documented) | `machine_learning.py` docstring, §12 | — | ✅ |
| Chronological split (Jan train/val, Feb test, Mar stream) | `chronological_split`, §16 | `test_chronological_split` | ✅ |
| Baseline + Linear Regression + Random Forest | §17–§19 | `test_machine_learning` | ✅ |
| StringIndexer/OneHotEncoder/VectorAssembler, handleInvalid | `_feature_stages` | `test_rf_pipeline_handles_unseen_categories` | ✅ |
| MAE/RMSE/R², baseline comparison, model comparison table | §20–§21 | `test_evaluate_predictions` | ✅ |
| Select on validation only; test on Feb after selection | `train_and_evaluate`, §21 | — | ✅ |
| Save/reload PipelineModel; consistent predictions | §22 | `test_model_save_load_consistency` | ✅ |
| Honest reporting (baseline vs ML) | `baseline_outperformed_ml_on_validation` | — | ✅ |

## Task 4 — Airflow

| Requirement | File/Section | Test | Status |
|---|---|---|---|
| Real DAG with correct dependency order | `dags/nyc_taxi_pipeline.py`, §27 | `test_airflow_dag` | ✅ |
| Scheduling + manual trigger | `schedule='@daily'`, `catchup=False`, tz-aware start_date (BD-01) | `test_dag_schedule_and_safety` | ✅ |
| Retries, retry delay, timeouts, logging | `default_args`, `TASK_TIMEOUTS`, small XCom (BD-01) | `test_dag_schedule_and_safety`, `test_subprocess_timeout_raises`, `test_success_returns_small_xcom` | ✅ |
| Failure propagation | subprocess non-zero → retryable `AirflowException` (BD-01) | `test_failure_raises_retryable_exception` | ✅ |
| Safe reruns / no overlap | `max_active_runs=1`, idempotent overwrite | — | ✅ |
| Invokes real Spark implementation (no placeholders) | subprocess to `src` modules | `test_integration` | ✅ |
| Scheduler-managed DagRun | **Actual scheduler** (not `dags test`): auto-scheduled + manual DagRun, all 5 tasks success, 18/18 validate PASS (R3-01) | — | ✅ |

## Integration & quality

| Requirement | Where | Test | Status |
|---|---|---|---|
| Batch→ML→Streaming→Validation connected | `src/*` + DAG | `test_integration` | ✅ |
| Shared schemas/features across stages | `src/config.py`, shared `src` modules | — | ✅ |
| Notebook Run All from fresh kernel | `notebooks/NYC_Taxi_Big_Data.ipynb` | `test_notebook`, nbconvert execute | ✅ |
| Tests with pytest | `tests/` | 109 distinct passed cases across two tested commits (see local evidence) | ✅ |
| README with runnable commands | `README.md` | — | ✅ |
| Mermaid architecture diagram | README §architecture, notebook §5 | — | ✅ |

## Engineering gates

| Gate | Status |
|---|---|
| G0 Repository & requirements | ✅ |
| G1 Dataset & environment | ✅ (local official DEMO verified) |
| G2 Batch processing | ✅ (local official DEMO verified) |
| G3 Machine learning | ✅ (local official DEMO verified) |
| G4 Structured streaming | ✅ (local official DEMO verified) |
| G5 Apache Airflow | ✅ (actual scheduler, two official runs; failure propagation covered by tests) |
| G6 Integration & notebook | ✅ (official notebook Run All + HTML + 18/18 validation + 109 distinct passed tests) |
| G7 Independent review & owner acceptance | 🟦 Owner acceptance and merge pending; technical execution verified |
