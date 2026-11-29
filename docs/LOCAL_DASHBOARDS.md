# Local dashboards (Linux / Windows WSL2)

Use Python 3.11, Java 17, and the two environments in the README. Run from the
repository root inside Linux; Windows users can open a PowerShell terminal
and enter `wsl -d Ubuntu`. Use a path without spaces for the Spark History
JVM options. The launcher is deliberately local/demo-only and does not
expose services to the network, reset DBs, activate DAGs, or trigger runs.

First-time Airflow setup (skip user creation if already present):
```bash
source scripts/dashboard_env.sh
airflow db migrate
airflow users create --username admin --firstname NYC --lastname Taxi --role Admin --email admin@example.com
```
Default metadata directory: `~/.airflow-nyc-taxi-official`. Do not point this
SQLite demo configuration at a production Airflow installation.

Three separate terminals (one per service):
```bash
bash scripts/start_dashboard.sh scheduler
bash scripts/start_dashboard.sh webserver
bash scripts/start_dashboard.sh history
```
Run each line in its own terminal, not sequentially in one. If a service is
already running, reuse it instead of launching a duplicate.
Open http://127.0.0.1:8080 and http://127.0.0.1:18080.
Airflow: unpause the DAG to enable its daily schedule, or trigger manually
only when no run is active. Both overwrite generated pipeline artifacts;
save evidence before another execution. Spark UI during processing normally
uses port 4040; History Server displays completed apps.

Health checks from Linux:
```bash
source scripts/dashboard_env.sh
airflow jobs check --job-type SchedulerJob --local
curl -fsS http://127.0.0.1:8080/health
curl -fsS http://127.0.0.1:18080/api/v1/applications
```
Check the JSON scheduler status, not just the HTTP status.
Stop foreground services with Ctrl+C after tasks finish. To avoid a new daily
run while preserving the final outputs, pause the DAG in Airflow once all
runs are terminal. No database reset is necessary.

The owner's personalized Windows BAT V4 is a separate local convenience
file. The portable Bash entry points above incorporate the same proven
PATH, single-web-worker, and IPv4 settings, without hardcoding a Linux user
or home directory. A smoke test of these new entry points is pending.
