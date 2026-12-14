# Fresh Windows / WSL2 setup and offline launch

This is the repeatable DEMO setup for a new team member. Run each command separately and stop on errors. Do not run the notebook, CLI pipeline and Airflow DAG concurrently: they share generated output directories.

## 1. Windows and Ubuntu

Open ordinary PowerShell. Check WSL:

```powershell
wsl --list --verbose
```

If Ubuntu is absent, use an administrator PowerShell to install it:

```powershell
wsl --install -d Ubuntu
```

Restart if requested and complete the first Ubuntu user/password setup. Ubuntu must be WSL2. Return to ordinary PowerShell under the Windows account that owns the distribution:

```powershell
wsl -d Ubuntu
```

Use the Ubuntu shell for all remaining commands unless stated otherwise.

## 2. System dependencies and clone

```bash
sudo apt update
sudo apt install -y git curl ca-certificates python3-venv openjdk-17-jre-headless iproute2 procps util-linux
mkdir -p ~/Projects
cd ~/Projects
git clone https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline.git
cd NYC-Taxi-Big-Data-Pipeline
git log -1 --oneline
git remote -v
java -version
python3 --version
```

The public repository does not require a token for clone. If already cloned, use the existing checkout; inspect local changes before updating. Do not delete the checkout.

## 3. Python 3.11.18 and isolated environments

The operating system's default Python may be 3.14; do not replace it. Use a separate Python 3.11.18, as used in the reference setup. Internet is required initially.

```bash
python3 -m venv "$HOME/.uv-bootstrap"
"$HOME/.uv-bootstrap/bin/python" -m pip install uv
"$HOME/.uv-bootstrap/bin/uv" python install 3.11.18
"$HOME/.uv-bootstrap/bin/uv" python find 3.11.18
"$HOME/.uv-bootstrap/bin/uv" venv --python 3.11.18 --seed .venv
"$HOME/.uv-bootstrap/bin/uv" venv --python 3.11.18 --seed .venv-airflow
.venv/bin/python --version
.venv-airflow/bin/python --version
```

## 4. Install and check dependencies

```bash
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt
.venv-airflow/bin/python -m pip install --upgrade pip
.venv-airflow/bin/python -m pip install "apache-airflow==2.10.5" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
.venv-airflow/bin/python -m pip install pytest==8.3.3
.venv/bin/python -m pip check
.venv-airflow/bin/python -m pip check
.venv/bin/python -c "import pyspark; print(pyspark.__version__)"
.venv-airflow/bin/airflow version
```

Expected: both pip checks report no broken requirements; Spark 3.5.4, Airflow 2.10.5.

## 5. First online run

```bash
source scripts/dashboard_env.sh
export NYC_TAXI_MODE=DEMO
export NYC_TAXI_USE_FIXTURE=0
export NYC_TAXI_OFFLINE=0
.venv/bin/python -m src.download_data --mode DEMO
cat outputs/reports/dataset_provenance.json
.venv/bin/python -m src.batch_processing
.venv/bin/python -m src.machine_learning
.venv/bin/python -m src.streaming --fresh true --max-batches 8 --drain-timeout 180
.venv/bin/python -m src.validate_outputs
cat outputs/reports/validation_report.json
.venv/bin/python -c 'import json; p=json.load(open("outputs/reports/validation_report.json")); assert p["overall"]=="PASS"; assert p["checks_passed"]==p["checks_total"]==18; print("FINAL VALIDATION: 18/18 PASS")'
```

Official data is downloaded once; the DEMO subset contains 100,000 rows per month before cleaning. Do not use synthetic fixtures for this verification.

## 6. VS Code and Jupyter

Install desktop VS Code on Windows if absent, then install Microsoft's WSL extension. In Ubuntu, from the project root:

```bash
.venv/bin/python -m ipykernel install --user --name nyc-taxi-big-data --display-name "NYC Taxi Big Data (Python 3.11)"
code .
```

Verify the lower-left remote indicator says **WSL: Ubuntu**. Install Microsoft Python, Jupyter, Python Environments and Pylance into the WSL extension host as needed. Open `notebooks/NYC_Taxi_Big_Data.ipynb` and select the registered kernel or the project `.venv/bin/python`. The tracked notebook includes saved outputs; Run All is necessary to establish a fresh execution on this machine. Finish it before starting Airflow. Do not push incidental notebook output changes.

## 7. Initialize Airflow once

```bash
source scripts/dashboard_env.sh
airflow db migrate
airflow users create --username admin --firstname Local --lastname Admin --role Admin --email admin@example.com
airflow users list
airflow dags list
airflow dags list-import-errors
```

Choose a local password interactively; do not commit it. If the account already exists, skip creation. Expect the DAG `nyc_taxi_pipeline` and no import errors.

## 8. Start all dashboards (offline/cache-only)

From Ubuntu in the project root:

```bash
bash scripts/Start_NYC_Taxi_Offline_Linux.sh
```

The launcher assumes the default clone location `~/Projects/NYC-Taxi-Big-Data-Pipeline`. For a different checkout location:

```bash
NYC_TAXI_PROJECT="$PWD" bash scripts/Start_NYC_Taxi_Offline_Linux.sh
```

It checks the Python environments, Java executable, Airflow metadata DB and four nonempty official raw files; starts or reuses verified offline services; checks local HTTP endpoints and scheduler heartbeat; requests VS Code and Windows browser tabs via WSL interop. It does not install packages or trigger the DAG manually. VS Code and extensions must already be installed and initialized for offline use.

- Airflow: http://localhost:8080 (login with the local admin username/password).
- Spark History Server: http://localhost:18080.
- Spark live UI: http://localhost:4040 (or next available port) while Spark is running.

Keep Ubuntu running. Logs and PID records: `~/.nyc-taxi-dashboard-launcher/`. The older Linux launcher `scripts/Start_NYC_Taxi_Dashboards_Linux.sh` is retained for reference; it starts the services but does not reopen VS Code or reuse running services. Use only one launcher. The older Windows BAT launchers are not the recommended portable entry point.

## 9. Airflow run and offline verification

Unpause the DAG. If it starts on its own schedule, follow that run rather than triggering another. Otherwise trigger once. In Grid, all five tasks must succeed. Avoid concurrent runs of the notebook or CLI stages.

After the run, execute:

```bash
source scripts/dashboard_env.sh
airflow dags list-runs -d nyc_taxi_pipeline
airflow jobs check --job-type SchedulerJob --local
.venv/bin/python -c 'import json; p=json.load(open("outputs/reports/dataset_provenance.json")); assert p["acquisition"]=="local_cache"; assert p["blocked"] is False; print("OFFLINE DATA: PASS")'
.venv/bin/python -c 'import json; p=json.load(open("outputs/reports/validation_report.json")); assert p["overall"]=="PASS"; assert p["checks_passed"]==p["checks_total"]==18; print("FINAL VALIDATION: 18/18 PASS")'
```

For a stronger disconnected-network test, first complete the online setup and stop any online meeting that needs connectivity. Disconnect external networking, keep the local WSL environment running, and start a NEW DAG run. Confirm its run ID, all five task successes, cache provenance and final 18/18 report before reconnecting. Do not mistake a previous run's results for a new test. A cache-only mode is not itself proof that external networking was disconnected.

## Troubleshooting

- WSL distribution-not-found when launching BAT: check `wsl --list --verbose` in ordinary PowerShell and use the working Ubuntu shell. WSL registration is associated with the Windows user; the exact cause of the prior BAT failure was not established. Do not unregister or reinstall Ubuntu to resolve it.
- VS Code Jupyter reports missing Python extension / win32 workspace: reopen with `code .` inside Ubuntu, confirm WSL remote mode, then install Python and Jupyter in WSL.
- Airflow command not found: run `source scripts/dashboard_env.sh` inside the project.
- Missing Airflow DB: perform step 7. If the password was forgotten, use `airflow users reset-password --username admin` after sourcing the environment.
- Ports 8080/18080 occupied or untracked scheduler: inspect existing services/logs; do not kill unknown processes or start duplicates. The launcher may leave previously started services running if a later check fails.
- Scheduler heartbeat may be stale while the SequentialExecutor is busy; check task state and recheck heartbeat after completion. SQLite and SequentialExecutor are for local demos, not production.
- Missing raw files: return online and run step 5. Offline mode intentionally refuses missing data; it never substitutes a fixture.

## Verification status

- Original owner's official DEMO runs and cache-only V7 verification are documented in [OFFLINE_VERIFICATION_V7.md](OFFLINE_VERIFICATION_V7.md).
- On 14 December 2026, a second Windows/WSL2 team machine cloned commit `a88215aa1f886ceef5f2b38af8ffe0b41f514edf`. Python 3.11.18, Java 17, Spark 3.5.4, Airflow 2.10.5 were used. The team reported a successful fresh setup, a successful Airflow run (five green tasks, 2m46s displayed in Grid), successful 18/18 final validation, local-cache acquisition, and healthy scheduler after the run. The Linux offline launcher was subsequently reported working. The exact tested launcher bytes are preserved in this repository.
- A full disconnected-network DAG run on that second machine, a third-machine qualification, and FULL-mode end-to-end execution are not established by this report. No hosted CI result is claimed. The new launchers and documentation do not modify pipeline, model, notebook or dataset code.
