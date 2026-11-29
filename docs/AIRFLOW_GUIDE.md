# Apache Airflow Guide

Airflow orchestrates the four pipeline stages as real Spark tasks. It lives in a
**separate virtual environment** (`.venv-airflow`) because Airflow and Spark can
have conflicting transitive dependencies; each Airflow task invokes the Spark
environment (`.venv`) via subprocess.

## 1. DAG

File: `dags/nyc_taxi_pipeline.py`
DAG id: `nyc_taxi_pipeline`

Dependency order (each task fails the next on error):

```
download_and_validate_data
    -> batch_processing
        -> train_and_evaluate_model
            -> replay_and_streaming_inference
                -> validate_outputs_and_generate_report
```

* `schedule='@daily'` with `catchup=False` and timezone-aware `start_date`
  (pendulum UTC) — BD-01.
* `max_active_runs=1` — no overlapping runs (idempotent overwrite).
* `retries=2`, `retry_delay=1 minute`, per-task `execution_timeout` (bounded via
  `TASK_TIMEOUTS` dict) — BD-01.
* XCom returns are small (task name + exit code, not full output) — BD-01.
* No expensive work at DAG import time (tasks run Spark via subprocess).

Each task is a `PythonOperator` that runs the matching `src` module in the Spark
venv via `subprocess` and raises **`AirflowException`** (retryable, not
`AirflowFailException`) on non-zero exit, so a failed Spark stage fails the
Airflow task and blocks downstream tasks — while still allowing Airflow's retry
mechanism to kick in — BD-01.

## 2. Configuration (environment variables)

| Variable | Default | Purpose |
|----------|---------|---------|
| `NYC_TAXI_SPARK_PYTHON` | `<repo>/.venv/bin/python` | Spark venv python for tasks |
| `NYC_TAXI_MODE` | `DEMO` | DEMO or FULL |
| `NYC_TAXI_USE_FIXTURE` | `0` | `1` = use the synthetic fixture (sandbox/CI) instead of downloading |
| `NYC_TAXI_STREAM_BATCHES` | `8` | producer batches for the streaming task |
| `NYC_TAXI_STREAM_DRAIN_TIMEOUT` | `120` | seconds to wait for the stream to drain |

When `NYC_TAXI_USE_FIXTURE=1`, the download task runs `src.fixture_data` instead
of `src.download_data` (the official host is unreachable in the sandbox).

## 3. Installation (separate Airflow venv)

```bash
python3.11 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==2.10.5" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
.venv-airflow/bin/pip install "pytest==8.3.3"   # for the DAG tests
```

Verified versions in this project: Airflow **2.10.5**, Python **3.11**,
`pip check` clean.

## 4. Initialize and start Airflow

From repository root, source the environment in every terminal that runs
Airflow. The default is the official DEMO dataset; set the fixture flag
explicitly only for isolated tests.

```bash
source scripts/dashboard_env.sh
airflow db migrate
# First time only; enter a local password when prompted.
airflow users create --username admin --firstname NYC --lastname Taxi \
    --role Admin --email admin@example.com
# Separate terminal windows:
bash scripts/start_dashboard.sh scheduler
bash scripts/start_dashboard.sh webserver
```

Open http://127.0.0.1:8080. The Airflow venv's bin directory must precede
other Python environments on PATH because SequentialExecutor starts child
tasks with the bare `airflow` executable. A single web worker reduces
SQLite write contention. Neither SQLite nor SequentialExecutor is a
production deployment choice. See [local dashboards](LOCAL_DASHBOARDS.md).

## 5. Enable, trigger, and monitor

1. In the UI, find `nyc_taxi_pipeline` and toggle it **ON** (unpause).
2. Click **Trigger DAG** (▶) for a manual run.
3. Watch task states turn green in **Graph** / **Grid** view.
4. Click a task → **Log** to inspect Spark output.

## 6. Trigger a single task (no scheduler needed)

```bash
.venv-airflow/bin/airflow tasks test nyc_taxi_pipeline download_and_validate_data 2024-01-01
.venv-airflow/bin/airflow tasks test nyc_taxi_pipeline batch_processing 2024-01-01
# ... and so on for each task in dependency order
```

## 7. Verify output artifacts

After a successful run, check:

```bash
ls outputs/cleaned/                 # 2024-01/02/03_cleaned.parquet
ls models/trip_duration_model       # saved PipelineModel
cat outputs/reports/validation_report.json   # "overall": "PASS"
```

## 8. Troubleshooting

* **DAG not found:** ensure `AIRFLOW__CORE__DAGS_FOLDER` points at `dags/`.
* **Task fails with "No module named 'src'":** `NYC_TAXI_SPARK_PYTHON` must point
  at the Spark venv python, and the repo root must be the cwd (the DAG sets cwd
  to `PROJECT_ROOT`).
* **Java not found in the task:** `src/config.py` auto-detects `jdk4py` if
  `JAVA_HOME` is unset; install OpenJDK 17 or `pip install jdk4py==17.0.9.2`.
* **Streaming task hangs:** it is bounded (`max_batches` + `drain_timeout`); if
  needed, raise `NYC_TAXI_STREAM_DRAIN_TIMEOUT`.

## 9. Verified in this project (R3-01)

**Actual scheduler-managed execution** (not `airflow dags test`):

* DAG import via `DagBag` — no import errors.
* **Airflow scheduler started** with SequentialExecutor + sqlite metadata DB.
* Scheduler discovered the DAG and **automatically created a scheduled DagRun**
  (`scheduled__2026-11-27T00:00:00+00:00`) — demonstrating the `@daily` schedule.
* Scheduler also picked up a manually triggered DagRun (`manual__r3_final`).
* All 5 tasks executed in dependency order via the scheduler: **all success**
  (try=1, no retries needed).
* Validation: 18/18 PASS. Manifest: all 3 stages same execution_id.
* Scheduler stopped cleanly via SIGTERM (graceful exit).

> **Important:** `airflow dags test` runs a local test DagRun without the
> scheduler service — it does NOT constitute scheduler-managed execution. The
> evidence above is from the actual `airflow scheduler` process.

* 7 Airflow unit tests pass in `.venv-airflow`.
* All five tasks executed successfully via `airflow tasks test` on the synthetic
  fixture (batch → train → stream → validate → `PASS 10/10`).

## 10. Local official-data verification (2026-11-29)

Both the scheduled and manual DagRuns succeeded with all five tasks and
18/18 final checks on official DEMO data. See [local evidence](LOCAL_OFFICIAL_VERIFICATION_20261129.md).
The first scheduled attempt exposed the missing Airflow PATH; the scheduler
was restarted with the corrected PATH and recovered that run. No task was
manually marked successful.
