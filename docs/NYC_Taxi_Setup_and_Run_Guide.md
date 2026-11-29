# NYC Taxi Intelligence — Setup, Run and Demo Guide

**For all three team members | Windows 11 + WSL2 Ubuntu / Linux | 29 November 2026**

Repository: https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline

This repository is a clean delivery snapshot of the completed project.
Original development history and review evidence are preserved at:
https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline-Backup

Original merged commit:
`d584f72f7603361cdfa7f2d520eb981e33dfdf9a`.

Historical verification SHAs refer to the backup repository.

## 1. What you need

- Windows with WSL2 Ubuntu (or native Linux), Git, Java 17, Python 3.11, VS Code with Microsoft WSL, Python and Jupyter extensions.
- Internet for dependency installation and official NYC TLC downloads. A laptop with about 8 GB RAM available to WSL is a sensible starting point, not a measured minimum. Allow several GB of disk space for dependencies, raw data, temporary Spark files and results.
- GitHub access if the repository is private; ask the owner for access. Never share tokens/passwords. Use a path without spaces inside the Linux filesystem.
- Two Python environments are required: `.venv` (Spark/notebook) and `.venv-airflow` (Airflow). Do not install both into one environment.

## 2. Install WSL and enter Ubuntu (Windows only)

If Ubuntu is not installed, run in Windows PowerShell as Administrator:

```powershell
wsl --install -d Ubuntu
```

Follow Windows restart instructions if prompted, open Ubuntu and create your Linux user/password. If Ubuntu is already installed, skip installation. Verify from PowerShell:

```powershell
wsl --list --verbose
wsl -d Ubuntu
```

The distribution should be WSL version 2. All `bash` blocks below run at the Linux `$` prompt, not at a `PS C:\...>` prompt. Never run `wsl --unregister` to troubleshoot; it deletes the distribution. If WSL access is denied, try an elevated PowerShell; persistent access errors require investigation of the existing WSL installation.

## 3. Install Git, Java and Python 3.11

In Ubuntu:

```bash
sudo apt update
sudo apt install -y git curl ca-certificates python3-venv openjdk-17-jre-headless
java -version
git --version
```

Ubuntu's system Python may be newer than 3.11. Do not replace it. The following uses a separate bootstrap environment to install uv and its managed Python 3.11, as used in the local verification:

```bash
python3 -m venv "$HOME/.uv-bootstrap"
"$HOME/.uv-bootstrap/bin/python" -m pip install uv
UV="$HOME/.uv-bootstrap/bin/uv"
"$UV" python install 3.11
PY311="$("$UV" python find 3.11)"
"$PY311" --version
```

Expected Python 3.11.x and Java 17. A patch version other than 3.11.18 can work but was not the exact tested version.

## 4. Clone the delivery repository

```bash
mkdir -p ~/Projects
cd ~/Projects
git clone https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline.git
cd NYC-Taxi-Big-Data-Pipeline
git branch --show-current
git rev-parse HEAD
```

Use the main branch. Do not clone over an existing project directory.
Historical verification commits are retained in the backup repository.

## 5. Build the two environments (one-time)

Run from the project root:

```bash
(
set -e
UV="$HOME/.uv-bootstrap/bin/uv"
PY311="$("$UV" python find 3.11)"
"$UV" venv --python "$PY311" --seed .venv
.venv/bin/python -m pip install -r requirements.txt
"$UV" venv --python "$PY311" --seed .venv-airflow
.venv-airflow/bin/python -m pip install 'apache-airflow==2.10.5' \
  --constraint 'https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt'
.venv-airflow/bin/python -m pip install 'pytest==8.3.3'
.venv/bin/python -m pip check
.venv-airflow/bin/python -m pip check
.venv/bin/python -c 'import pyspark, nbconvert; print(pyspark.__version__, nbconvert.__version__)'
.venv-airflow/bin/airflow version
.venv/bin/python -m ipykernel install --user --name nyc-taxi-big-data \
  --display-name 'NYC Taxi Big Data (Python 3.11)'
)
```

If the constraints URL is blocked in WSL, download the same file using Windows and give pip the corresponding `/mnt/c/.../constraints-3.11.txt` path. Do not substitute unconstrained Airflow silently. Expected Spark 3.5.4, Airflow 2.10.5, nbconvert 7.16.6. Do not rerun venv creation over working environments merely to start the project.

## 6. Open VS Code correctly

In Windows VS Code install **WSL** (Microsoft), then from Ubuntu in the repository run:

```bash
cd ~/Projects/NYC-Taxi-Big-Data-Pipeline
code .
```

Confirm bottom-left says `WSL: Ubuntu`. If opened as a Windows UNC folder, use Command Palette (`Ctrl+Shift+P`) → `WSL: Reopen Folder in WSL`. Install Python/Jupyter extensions on the WSL side when prompted. Use `Python: Select Interpreter` → `.venv/bin/python`. In a new VS Code terminal confirm `pwd` is under `/home/.../Projects/` and `uname -s` says Linux. Open `notebooks/NYC_Taxi_Big_Data.ipynb`, choose `NYC Taxi Big Data (Python 3.11)` or the `.venv` interpreter, not the Airflow kernel.

## 7. Download real data and execute Spark

Run from the root in a Bash terminal. First-time download needs internet. Use DEMO (100,000 official rows/month) for classroom demonstrations. FULL is implemented but not end-to-end verified; do not claim full-data metrics. Synthetic fixtures are exclusively explicit test opt-in.

```bash
(
set -e
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export NYC_TAXI_MODE=DEMO NYC_TAXI_USE_FIXTURE=0
unset PYSPARK_PYTHON PYSPARK_DRIVER_PYTHON
.venv/bin/python -m src.download_data --mode DEMO
.venv/bin/python -m src.batch_processing
.venv/bin/python -m src.machine_learning
.venv/bin/python -m src.streaming --fresh true --max-batches 8 --drain-timeout 180
.venv/bin/python -m src.validate_outputs
cat outputs/reports/validation_report.json
)
```

Expected verification reference: 18/18 PASS, 1,600 predictions and 8 nonempty micro-batches, 9 business analyses; counts/metrics can vary if input or Spark partition layout changes. Raw data has 9,554,778 rows across three months; this run actually processes 300,000 DEMO records, not all raw records. `scripts/run_demo_pipeline.sh` is another CLI shortcut, but its default streaming configuration uses **3 batches**, not the 8-batch reference run. Airflow also downloads/prepares inputs and runs all stages, so use either CLI or Airflow for a given run, not both concurrently.

## 8. Notebook and HTML report

After official data is available, in VS Code click **Run All** in the notebook with the Spark kernel. Set the official DEMO flags in the notebook's environment; if in doubt, use the reproducible Bash command below. The notebook initializes/executes its pipeline; do not run it while Airflow is processing. Save a separate executed copy rather than modifying tracked notebook source.

```bash
(
set -e
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=127.0.0.1
export NYC_TAXI_MODE=DEMO NYC_TAXI_USE_FIXTURE=0
unset PYSPARK_PYTHON PYSPARK_DRIVER_PYTHON
OUT="$HOME/nyc-taxi-verification"
mkdir -p "$OUT"
.venv/bin/jupyter nbconvert --to notebook --execute notebooks/NYC_Taxi_Big_Data.ipynb \
  --ExecutePreprocessor.kernel_name=nyc-taxi-big-data \
  --ExecutePreprocessor.timeout=900 \
  --output NYC_Taxi_Big_Data_Official_Executed.ipynb --output-dir "$OUT"
.venv/bin/jupyter nbconvert --to html "$OUT/NYC_Taxi_Big_Data_Official_Executed.ipynb" --output-dir "$OUT"
)
```

Expected reference: 59 total cells, 26 code cells executed, zero errors, validation 18/18. HTML is optional for viewing, not needed for execution.

## 9. Airflow setup and actual scheduler run

Use the portable scripts in the pre-merge checkpoint. These were added after runtime verification; perform the smoke checks below. For a new installation only, set up the database and user. Existing owners already have a database/account and should skip user creation and unnecessary reinitialization. Default Airflow home is `~/.airflow-nyc-taxi-official`; do not share a metadata database across simultaneous checkouts.

```bash
source scripts/dashboard_env.sh
command -v airflow
airflow version
airflow db migrate
airflow users create --username admin --firstname NYC --lastname Taxi \
  --role Admin --email admin@example.com
```

Choose a local password interactively. `command -v airflow` must show the repository's `.venv-airflow/bin/airflow`. The scripts set this PATH for child processes, the Spark Python separately, official DEMO mode, one web worker, SQLite and SequentialExecutor. These are local demo settings, not production settings.

Open three independent VS Code Bash terminals, each at the project root. Run **one command per terminal**, leaving them open. Do not start a duplicate if the service is already running.

| Terminal | Command | Browser |
|---|---|---|
| 1 | `bash scripts/start_dashboard.sh webserver` | http://127.0.0.1:8080 |
| 2 | `bash scripts/start_dashboard.sh scheduler` | Airflow schedules tasks |
| 3 | `bash scripts/start_dashboard.sh history` | http://127.0.0.1:18080 |

Health check in a fourth terminal:

```bash
source scripts/dashboard_env.sh
airflow jobs check --job-type SchedulerJob --local
curl -fsS http://127.0.0.1:8080/health; echo
curl -fsS http://127.0.0.1:18080/api/v1/applications; echo
```

Check scheduler and metadatabase both healthy. Open Airflow from Windows browser, login, unpause `nyc_taxi_pipeline`, allow the daily schedule to create a run. `@daily` with `catchup=False`, `max_active_runs=1`. After the scheduled run completes, use **Trigger DAG** once to test manual execution. Check Grid/Graph: all five tasks dark green. Never manually mark tasks successful. Save evidence before a subsequent run overwrites outputs. The previously verified manual run took ~7m21s on one laptop; timing varies.

```bash
source scripts/dashboard_env.sh
airflow dags list-runs -d nyc_taxi_pipeline
# Replace RUN_ID with the exact ID shown by the command above.
airflow tasks states-for-dag-run nyc_taxi_pipeline 'RUN_ID'
cat outputs/reports/validation_report.json
```

## 10. Spark UI and History Server

Spark runs as a local application when CLI, notebook or Airflow executes it; there is no separate Spark cluster to start for this project. Live Spark UI is normally http://127.0.0.1:4040 while an app runs (port may increment). History Server on 18080 replays saved event logs in `outputs/spark-events/` after apps finish. It does not run the pipeline itself. Start it using `bash scripts/start_dashboard.sh history` as above.

Open the Batch app → Jobs, Stages, SQL/DataFrame; ML app → Jobs, Executors; Streaming app → Structured Streaming → `taxi_predictions`, `taxi_aggregates`. Explain jobs vs stages vs tasks, shuffle, executor cores, and input/processing rates. Spark local mode is not a distributed multi-node deployment. Streaming is real Structured Streaming over progressively published historical March events, not a live NYC external feed.

## 11. Dashboard launcher

The owner's Windows launcher is:
`scripts/Start_NYC_Taxi_Dashboards_V6.bat`.

It uses the owner's existing WSL project and configuration,
starts Airflow and Spark History Server, and opens VS Code.

Other team members should use the portable Bash scripts
described in section 9.

Do not launch duplicate services.

## 12. Files, evidence and safe shutdown

| Path | Contents |
|---|---|
| `data/raw/`, `data/demo/` | downloaded official inputs and sample |
| `outputs/cleaned/`, `outputs/analysis/` | cleaned Parquet and nine analyses |
| `outputs/reports/` | dataset provenance, quality, ML metrics, streaming progress, validation, manifest |
| `models/trip_duration_model/` | selected saved Spark PipelineModel |
| `outputs/streaming/` | replay files, checkpoints, predictions and aggregates |
| `outputs/spark-events/` | Spark History logs |

Data, outputs and models are generated locally and gitignored. Preserve evidence before reruns:

```bash
mkdir -p "$HOME/nyc-taxi-verification/evidence-$(date +%Y%m%d-%H%M%S)"
# Copy reports to a separate folder of your choice; do not overwrite old evidence.
```

Save screenshots of Airflow Grid/Graph (scheduled and manual) and Spark History. When all runs are terminal, pause the DAG if you want no new scheduled run. Stop each foreground service with Ctrl+C. Do not delete the database or event logs, and do not run fixture tests in the real-data checkout. Use a disposable Git worktree with its own output paths and separate environments for regression tests; see README for suite commands. 109 distinct test cases passed across two commits, not a single complete run at the documentation SHA.

## 13. Troubleshooting

| Symptom | Check / remedy |
|---|---|
| `FileNotFoundError: airflow`, scheduler dies | Source `scripts/dashboard_env.sh`, verify `command -v airflow`, restart scheduler alone. Existing queued runs may recover; inspect metadata before retriggering. |
| SQLite database locked | Local demo uses a single web worker; avoid duplicate services and excessive concurrent browser polling. Inspect logs; never reset DB as a first step. |
| Driver/worker Python mismatch | Both need Python 3.11; project defaults workers to `sys.executable`. Remove stale `PYSPARK_PYTHON` overrides. |
| Official data download fails | Read `dataset_provenance.json` failure stage; correct source/network/schema. Never silently switch to fixture. |
| HTML Mistune parser error | Use pinned nbconvert 7.16.6 and `pip check`; export already executed notebook without rerunning Spark. |
| Windows cannot open 18080 | Check `ss -ltnp`, `curl -I http://127.0.0.1:18080` in Ubuntu; History launcher includes Java IPv4 fix. Test Windows `curl.exe --noproxy "*" -I http://127.0.0.1:18080`. |
| Dashboard not reachable | Check local port and actual process/health; keep service terminal open. Do not disable firewall or stop unrelated processes. |

## 14. What to say in the discussion

The project connects real official historical taxi data, batch cleaning and analysis, chronological model training/evaluation, saved model inference on replayed events, and scheduled orchestration. Every team member must understand the complete pipeline and Spark UI. Original assignment asks for a live stream; explain the historical replay transparently and confirm instructor acceptance of the chosen input mechanism. Confirm dataset uniqueness with the instructor/team. No claim of a specific grade, production readiness, hosted CI, or FULL-mode verification is made.

Further reading in the repo: `README.md`, `docs/LOCAL_DASHBOARDS.md`, `docs/LOCAL_OFFICIAL_VERIFICATION_20261129.md`, `docs/REQUIREMENTS_CHECKLIST.md`, `docs/DISCUSSION_GUIDE.md`.
