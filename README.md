# NYC Taxi Intelligence — End-to-End Big Data Pipeline

![Python](https://img.shields.io/badge/Python-3.11-blue)
![Java](https://img.shields.io/badge/Java-17-orange)
![PySpark](https://img.shields.io/badge/PySpark-3.5.4-red)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE)
![License](https://img.shields.io/badge/Data-NYC%20TLC-yellow)

An integrated university Big Data project that analyzes historical NYC Yellow
Taxi trips, predicts trip duration with machine learning, replays March records
as a real-time stream, and orchestrates the whole pipeline with Apache Airflow.

**Spark SQL · Spark Structured Streaming · Spark ML · Apache Airflow** — working
together as **one connected pipeline**.

> Final delivery snapshot. Official DEMO execution was verified locally.
> Original development history and verification evidence are preserved
> in the backup repository.

---

## Project overview

| Stage | Technology | What it does |
|-------|-----------|--------------|
| Batch | Spark SQL | Cleans Jan 2024 trips and answers 9 business questions |
| ML | Spark ML | Predicts trip duration (minutes) before a trip begins |
| Streaming | Structured Streaming | Replays March events, predicts in real time, aggregates |
| Orchestration | Airflow | Runs all stages in order with retries & failure propagation |

## Business problem

A taxi company wants to understand demand patterns and predict how long a trip
will take **at booking time**, to improve dispatching, pricing, and customer
expectations.

## Pipeline architecture

```mermaid
flowchart TD
    A[Official NYC TLC Dataset] --> B[Download & Validate]
    B --> C[Batch Processing — Spark SQL]
    C --> D[Cleaned Historical Parquet]
    D --> E[Feature Engineering]
    E --> F[Spark ML Training & Evaluation]
    F --> G[Saved PipelineModel]
    G --> H[Historical Event Producer — March replay]
    H --> I[Spark Structured Streaming]
    I --> J[Real-Time Model Inference]
    I --> K[Real-Time Aggregations]
    J --> L[Persisted Outputs]
    K --> L
    L --> M[Final Validation & Reporting]
    N[Apache Airflow orchestrates every stage]
```

## Dataset

Official NYC Taxi & Limousine Commission **Yellow Taxi Trip Records** (Parquet).

* Listing: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
* Dictionary: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

| Month | Role |
|-------|------|
| January 2024 | Batch analysis + ML train/validation (chronological split) |
| February 2024 | ML final test set (untouched until model selection) |
| March 2024 | Real-time historical event replay (streaming) |

**DEMO mode** = small reproducible subset · **FULL mode** = complete datasets.

**Verified on official data (29 November 2026, WSL2):** the three official
Parquet files contain 9,554,778 rows. DEMO uses 100,000 rows per month
(300,000 total); 263,311 remain after business cleaning. The official source
is the default; synthetic fixtures require explicit opt-in. The original
development sandbox TLS restriction did not affect the successful local runs.
FULL-mode end-to-end execution has not been verified. See
[local verification evidence](docs/LOCAL_OFFICIAL_VERIFICATION_20261129.md).

## Repository structure

```text
NYC-Taxi-Big-Data-Pipeline/
├── README.md
├── requirements.txt            # Spark + notebook + tests
├── requirements-airflow.txt    # Airflow (separate venv)
├── pytest.ini
├── .gitignore
├── notebooks/
│   └── NYC_Taxi_Big_Data.ipynb   # main academic deliverable (Run All)
├── src/
│   ├── config.py              # paths, modes, dataset URLs, thresholds, Spark/Java
│   ├── download_data.py       # official download + SHA-256 + validation + DEMO subset
│   ├── fixture_data.py        # SYNTHETIC test fixture (not official data)
│   ├── batch_processing.py    # cleaning + features + 9 Spark SQL analyses
│   ├── machine_learning.py    # chronological split + LR + RF + save/reload
│   ├── event_producer.py      # March replay → atomic JSON event files
│   ├── streaming.py           # readStream/writeStream + inference + watermark
│   └── validate_outputs.py    # final validation gate
├── dags/
│   └── nyc_taxi_pipeline.py   # Airflow DAG
├── tests/                     # automated tests
├── scripts/
│   ├── build_notebook.py
│   ├── setup_env.sh
│   └── run_demo_pipeline.sh
├── data/                      # downloaded/generated datasets (gitignored)
├── outputs/                   # pipeline artifacts (gitignored)
├── models/                    # saved model (gitignored)
└── docs/                      # all documentation
```

## System prerequisites

* **Python 3.11**
* **Java 17** (OpenJDK). On Windows use **WSL2 Ubuntu**.
* Linux or WSL2 Ubuntu (Airflow does not run natively on Windows).

## Fresh Windows / WSL2 setup and offline launch

Follow the [fresh-machine setup guide](docs/WSL_FRESH_SETUP_AND_OFFLINE.md)
for Ubuntu, Python 3.11.18, two virtual environments, official data, VS Code,
Airflow and the Spark History Server.

After the one-time online setup, run from the repository root **inside Ubuntu**:

```bash
bash scripts/Start_NYC_Taxi_Offline_Linux.sh
```

This portable launcher uses the current Linux user's home directory, checks the
official cached files, starts or reuses the local services, and requests VS Code
and browser tabs. It does not install dependencies or manually trigger a DAG.
An unpaused DAG may run automatically. For a nondefault clone location, set
`NYC_TAXI_PROJECT="$PWD"` before invoking it.

A second Windows/WSL2 machine was reported successfully set up on 14 December
2026: one Airflow run succeeded (5/5 tasks, 2m46s), final validation 18/18,
local-cache acquisition and scheduler health confirmed by the team. The Linux
offline launcher was subsequently reported working on that machine. A new run
with networking physically disconnected was not independently established there.
See the [verification notes](docs/WSL_FRESH_SETUP_AND_OFFLINE.md#verification-status).

## Environment setup

### 1. Spark + notebook + tests environment

```bash
git clone https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline.git
cd NYC-Taxi-Big-Data-Pipeline
python3.11 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt
```

**Java:** install OpenJDK 17 (`sudo apt-get install -y openjdk-17-jre-headless` on
Debian/WSL2, or your distribution's package). If you cannot install a system JDK,
`pip install jdk4py==17.0.9.2` bundles Java 17 and `src/config.py` auto-detects it.

Local Spark sessions default their Python workers to the running interpreter
(`sys.executable`), so a Python 3.11 venv works even when the OS defaults to
Python 3.14. Explicit `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` overrides
are preserved; if set, they must be compatible with the driver.

Verify:

```bash
.venv/bin/python -c "import pyspark; print(pyspark.__version__)"   # 3.5.4
.venv/bin/python -m pip check                                       # no broken requirements
```

### 2. Airflow environment (separate venv)

```bash
python3.11 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==2.10.5" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
.venv-airflow/bin/pip install "pytest==8.3.3"
```

## Dataset download and preparation

```bash
# DEMO subset (recommended for laptops / classroom demos)
.venv/bin/python -m src.download_data --mode DEMO

# FULL official datasets
.venv/bin/python -m src.download_data --mode FULL
```

Provenance (sizes, SHA-256, row counts, schema) is written to
`outputs/reports/dataset_provenance.json`.

> If the official host is unreachable, generate the synthetic fixture with
> explicit opt-in:
> `NYC_TAXI_USE_FIXTURE=1 .venv/bin/python -m src.fixture_data` (for tests/sandbox
> only). Without `NYC_TAXI_USE_FIXTURE=1`, missing official data fails clearly
> with instructions — there is no silent auto-fallback (BD-03).

## DEMO mode execution

Run the whole pipeline as CLI modules (DEMO + official data after download):

```bash
.venv/bin/python -m src.batch_processing
.venv/bin/python -m src.machine_learning
.venv/bin/python -m src.streaming --max-batches 8
.venv/bin/python -m src.validate_outputs
```

Or in one command:

```bash
bash scripts/run_demo_pipeline.sh
```

## FULL mode execution

```bash
NYC_TAXI_MODE=FULL .venv/bin/python -m src.download_data --mode FULL
NYC_TAXI_MODE=FULL .venv/bin/python -m src.batch_processing
NYC_TAXI_MODE=FULL .venv/bin/python -m src.machine_learning
NYC_TAXI_MODE=FULL .venv/bin/python -m src.streaming --max-batches 8
NYC_TAXI_MODE=FULL .venv/bin/python -m src.validate_outputs
```

## Jupyter notebook

```bash
.venv/bin/jupyter notebook notebooks/NYC_Taxi_Big_Data.ipynb
```

Run All from a fresh kernel (official DEMO verified: 26/26 code cells, 0 errors,
validation 18/18 PASS; HTML export verified with nbconvert 7.16.6). The
notebook requires explicit fixture opt-in (`NYC_TAXI_USE_FIXTURE=1`) when the
official data is unavailable — no auto-fallback (BD-03).

Execute automatically (used for verification):

```bash
.venv/bin/jupyter nbconvert --to notebook --execute notebooks/NYC_Taxi_Big_Data.ipynb \
    --inplace --ExecutePreprocessor.timeout=900
```

## Spark SQL analysis overview

9 analyses with real Spark SQL (temp views, joins, window functions): demand by
hour, busiest pickup locations, longest-duration routes, demand by day of week,
revenue by hour, distance vs fare, payment distribution, weekend vs weekday,
passenger distribution. See notebook §13.

## Machine learning overview

Regression target: `trip_duration_min`. Pre-trip features: pickup hour, day of
week, pickup/drop-off location IDs, passenger count. Models: historical-mean
baseline, Linear Regression, Random Forest. Chronological split (Jan) + February
final test. Selection on validation RMSE only.

### Verified model results (official TLC DEMO subset)

| Model | January validation RMSE (min) | February test RMSE (min) | February test R² |
|-------|-----------------------------:|-------------------------:|-----------------:|
| Mean baseline | 11.9331 | 12.2422 | -0.0022 |
| **Linear Regression (selected)** | **9.3745** | **9.5572** | **0.3892** |
| Random Forest | 9.8933 | — | — |

Selected model test MAE: 6.3443 minutes. These are DEMO-subset results, not
population-wide official NYC TLC statistics. Both official Airflow runs
reproduced the reported test RMSE. Historical fixture results remain in
the verification report.

## Structured Streaming explanation

The producer replays March records as atomic JSON event files; a `readStream`
ingests them with `maxFilesPerTrigger=1` (one micro-batch per file), validates
events, loads the saved `PipelineModel`, writes per-event predictions to Parquet,
and runs a watermarked 15-minute windowed aggregation. Checkpointing prevents
duplicate output on restart (verified: resume with 0 new events → 0 new
predictions). Bounded termination makes it safe for Run All / Airflow / tests.

## Airflow setup and execution

See [Airflow guide](docs/AIRFLOW_GUIDE.md) and
[local dashboard instructions](docs/LOCAL_DASHBOARDS.md). The local launcher
uses separate environments, a single web worker and the Airflow venv on PATH.

```bash
# From repository root; initialize once, create an admin as documented.
source scripts/dashboard_env.sh
airflow db migrate
# In separate terminals, each from the repository root:
bash scripts/start_dashboard.sh scheduler
bash scripts/start_dashboard.sh webserver
# Open http://127.0.0.1:8080 and unpause the DAG.
```

Tasks: `download_and_validate_data → batch_processing → train_and_evaluate_model
→ replay_and_streaming_inference → validate_outputs_and_generate_report`.
Both scheduler-created daily and manually triggered runs succeeded on official DEMO data.

## Spark UI monitoring

While a Spark app runs, open `http://localhost:4040` (Spark picks 4041+ if busy).
The notebook prints `spark.sparkContext.uiWebUrl`. See `docs/SPARK_UI_GUIDE.md`
for Jobs, Stages, Tasks, Executors, SQL plans, DAGs, shuffles, and the
Structured Streaming tab. For completed runs, use
`bash scripts/start_dashboard.sh history` and open http://127.0.0.1:18080.

## Testing instructions

**Use a disposable checkout for tests**: integration tests overwrite generated
artifacts. Do not run fixture tests over valuable official outputs.

```bash
# Spark unit/regression suite (separate Airflow environment below)
.venv/bin/python -m pytest tests/ \
  --ignore=tests/test_airflow_dag.py --ignore=tests/test_integration.py \
  --ignore=tests/test_streaming_integration.py --ignore=tests/test_validation_exit.py \
  -m "not integration and not slow" -q
.venv/bin/python -m pytest tests/test_integration.py -v
.venv/bin/python -m pytest tests/test_streaming_integration.py -v
.venv/bin/python -m pytest tests/test_validation_exit.py -v
.venv-airflow/bin/python -m pytest tests/test_airflow_dag.py -v
```

109 distinct cases passed across the local 108-case full verification at
`9f26477` and the notebook HTML regression at `679e698` (four structural
notebook tests were repeated; counted once). No hosted CI result is claimed.

## Troubleshooting

* **`No module named 'pyspark'`** — activate `.venv` and `pip install -r requirements.txt`.
* **Java not found** — install OpenJDK 17 or `pip install jdk4py==17.0.9.2`.
* **`Illegal Parquet type: TIMESTAMP(NANOS)`** — only affects pandas-written
  fixtures; `src/fixture_data.py` already writes microsecond timestamps.
* **Streaming hangs** — raise `--drain-timeout` or `NYC_TAXI_STREAM_DRAIN_TIMEOUT`.
* **DAG not found in Airflow** — set `AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags`.

## Known limitations

* The original sandbox could not fetch official data; local official DEMO runs
  succeeded. FULL mode is implemented but its end-to-end performance and results
  have not been verified.
* `pickup_hour`/`day_of_week` treated as numeric for simplicity (cyclical encoding
  is a future improvement).
* `DOLocationID` used as a proxy for the planned destination.
* March replay is historical, not a live external feed.
* SQLite and SequentialExecutor are local development/demo choices, not
  production configuration. A real scheduler (not `airflow dags test`) ran
  both official DAG runs successfully.

## Academic project information

University Big Data Final Project — 15 marks, team of 3, deadline 19/12/2026.
Dataset uniqueness across teams must be confirmed by the repository owner.

Source attribution: **NYC Taxi & Limousine Commission — Yellow Taxi Trip Record
Data**. This project is for educational use only and is not production-ready.


## Team

| Member | Full name | Student ID |
|---|---|---|
| 1 | Muhammed Fathi Kamal | 42310346 |
| 2 | Mahmoud Sherif Mahmoud | 42310368 |
| 3 | Abdelrahman Mohamed Hafez | 42310129 |
| 4 | Zyad Mohamed Mohamed | 42310518 |

## Development provenance

This is a clean delivery snapshot of the original merged project.

- Original commit: `d584f72f7603361cdfa7f2d520eb981e33dfdf9a`
- Development and review history:
  https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline-Backup
- AI-assisted development and review used Arena and ChatGPT,
  with owner-supervised execution, testing and acceptance.
- Historical verification SHAs refer to the original repository.
- Original verification reports are preserved as historical evidence.
- Official DEMO mode was verified; FULL mode and hosted CI were not.

"# Big-Data-" 
