#!/usr/bin/env bash
set -Ee -o pipefail
project="$HOME/Projects/NYC-Taxi-Big-Data-Pipeline"
cd "$project" || { echo "ERROR: Project not found: $project"; exit 1; }
export NYC_TAXI_MODE=DEMO NYC_TAXI_USE_FIXTURE=0 NYC_TAXI_OFFLINE=1 NYC_TAXI_STREAM_BATCHES=8 NYC_TAXI_STREAM_DRAIN_TIMEOUT=180
source scripts/dashboard_env.sh
logdir="$HOME/.nyc-taxi-dashboard-launcher"
mkdir -p "$logdir"
exec 9>"$logdir/launcher.lock"
flock -n 9 || { echo 'ERROR: Another launcher is running.'; exit 1; }
check() { local description="$1"; shift; if "$@"; then echo "PASS: $description"; else echo "FAIL: $description"; exit 1; fi; }
check 'Project Python' test -x .venv/bin/python
check 'Airflow' test -x .venv-airflow/bin/airflow
check 'Airflow database' test -f "$AIRFLOW_HOME/airflow.db"
check 'Java' test -x "$JAVA_HOME/bin/java"
check 'Service script' test -r scripts/start_dashboard.sh
check 'Python dependencies' .venv/bin/python -c 'import pyspark; assert pyspark.__version__ == "3.5.4"'
for cmd in curl ss pgrep nohup; do check "$cmd available" command -v "$cmd"; done
# Refuse to start a second instance or overwrite existing service logs.
for port in 8080 18080; do
  if [[ -n "$(ss -H -ltn "sport = :$port")" ]]; then
    echo "ERROR: Port $port already in use. No new services started. Inspect existing dashboards."
    exit 1
  fi
done
if pgrep -u "$(id -u)" -af '^([^ ]*/python[0-9.]* )?([^ ]*/)?airflow (scheduler|webserver)( |$)' ; then
  echo 'ERROR: Airflow process already running. No new services started.'; exit 1
fi
for service in webserver scheduler history; do
  if [[ -f "$logdir/$service.pid" ]] && kill -0 "$(cat "$logdir/$service.pid")" 2>/dev/null; then
    echo "ERROR: Existing PID recorded for $service. Inspect it before relaunching."; exit 1
  fi
done
stamp="$(date +%Y%m%d-%H%M%S)-$$"
for service in webserver scheduler history; do
  logfile="$logdir/$service-$stamp.log"
  nohup bash scripts/start_dashboard.sh "$service" </dev/null >"$logfile" 2>&1 9>&- &
  pid=$!
  echo "$pid" > "$logdir/$service.pid"
  echo "$logfile" > "$logdir/$service.logpath"
  echo "STARTED: $service PID=$pid LOG=$logfile"
done
for ((i=0; i<90; i++)); do
  for service in webserver scheduler history; do
    pid="$(cat "$logdir/$service.pid")"
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "FAIL: $service exited; other services may still be running."
      tail -n 30 "$(cat "$logdir/$service.logpath")" || true
      exit 1
    fi
  done
  if curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:8080/health >/dev/null 2>&1 && curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:18080/api/v1/applications >/dev/null 2>&1; then
    echo 'PASS: Airflow and Spark History HTTP endpoints responded inside Ubuntu.'
    if timeout 15 airflow jobs check --job-type SchedulerJob --local; then
      echo 'PASS: Scheduler heartbeat.'
    else
      echo 'WARNING: Scheduler heartbeat not confirmed (may be busy). Inspect scheduler log and DAG state.'
      exit 2
    fi
    echo 'Open on Windows: http://localhost:8080 and http://localhost:18080'
    echo 'No manual DAG trigger issued. An unpaused DAG may run on its own schedule.'
    echo 'Keep Ubuntu running. Service logs and PID files: '"$logdir"
    exit 0
  fi
  sleep 2
done
echo 'ERROR: Dashboard readiness not confirmed. Services may still be running.'
for service in webserver scheduler history; do echo "=== $service ==="; tail -n 15 "$(cat "$logdir/$service.logpath")" || true; done
exit 2
