#!/usr/bin/env bash
# NYC Taxi DEMO: offline/cache-only launcher for an already provisioned WSL Ubuntu.
# Run from Ubuntu, not Windows. No install, download, DAG trigger, or process kill.
set -Ee -o pipefail
umask 077
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
check() { local label="$1"; shift; "$@" || fail "$label"; echo "PASS: $label"; }
project="${NYC_TAXI_PROJECT:-$HOME/Projects/NYC-Taxi-Big-Data-Pipeline}"
cd "$project" || fail "Project not found: $project"
project="$PWD"
export NYC_TAXI_MODE=DEMO NYC_TAXI_USE_FIXTURE=0 NYC_TAXI_OFFLINE=1 NYC_TAXI_STREAM_BATCHES=8 NYC_TAXI_STREAM_DRAIN_TIMEOUT=180
check 'Project environment script' test -r scripts/dashboard_env.sh
source scripts/dashboard_env.sh
logdir="$HOME/.nyc-taxi-dashboard-launcher"
mkdir -p "$logdir"
for cmd in flock curl ss pgrep nohup timeout readlink grep; do check "$cmd available" command -v "$cmd" >/dev/null; done
exec 9>"$logdir/launcher.lock"
flock -n 9 || fail 'Another launcher is running.'
echo '=== NYC Taxi Offline Linux Launcher ==='
echo "User: $(id -un) | Project: $PROJECT"
check 'Project Python 3.11' .venv/bin/python -c 'import sys; assert sys.version_info[:2] == (3,11)'
check 'Airflow Python 3.11 and Airflow 2.10.5' .venv-airflow/bin/python -c 'import sys,airflow; assert sys.version_info[:2] == (3,11); assert airflow.__version__ == "2.10.5"'
check 'Airflow database' test -s "$AIRFLOW_HOME/airflow.db"
check 'Java 17 executable' test -x "$JAVA_HOME/bin/java"
check 'Service script' test -r scripts/start_dashboard.sh
check 'Spark 3.5.4' .venv/bin/python -c 'import pyspark; assert pyspark.__version__ == "3.5.4"'
for file in yellow_tripdata_2024-01.parquet yellow_tripdata_2024-02.parquet yellow_tripdata_2024-03.parquet taxi_zone_lookup.csv; do
  check "Official cache: $file" test -s "data/raw/$file"
done
# The previous Linux launcher used the same PID/log records. Reuse only matching
# live project processes that actually inherited the required offline environment.
read_pid() { local f="$logdir/$1.pid"; [[ -r "$f" ]] || return 1; local p; read -r p < "$f" || return 1; [[ "$p" =~ ^[1-9][0-9]*$ ]] || return 1; printf '%s' "$p"; }
live() { kill -0 "$1" 2>/dev/null && [[ -r "/proc/$1/status" ]] && ! grep -Eq '^State:[[:space:]]+Z' "/proc/$1/status"; }
has_env() { tr '\0' '\n' < "/proc/$1/environ" 2>/dev/null | grep -Fx -- "$2" >/dev/null; }
owned() {
  local service="$1" pid="$2" cmdline
  live "$pid" || return 1
  [[ "$(stat -c %u "/proc/$pid")" == "$(id -u)" ]] || return 1
  has_env "$pid" "PROJECT=$PROJECT" && has_env "$pid" "AIRFLOW_HOME=$AIRFLOW_HOME" && has_env "$pid" 'NYC_TAXI_OFFLINE=1' && has_env "$pid" 'NYC_TAXI_MODE=DEMO' && has_env "$pid" 'NYC_TAXI_USE_FIXTURE=0' || return 1
  cmdline="$(tr '\0' ' ' < "/proc/$pid/cmdline")"
  case "$service" in
    webserver) [[ "$cmdline" == *'airflow webserver'* || "$cmdline" == *'gunicorn: master'* || "$cmdline" == *'airflow-webserver'* ]];;
    scheduler) [[ "$cmdline" == *'airflow scheduler'* ]];;
    history) [[ "$cmdline" == *'org.apache.spark.deploy.history.HistoryServer'* ]];;
  esac
}
port_used() { [[ -n "$(ss -H -ltn "sport = :$1")" ]]; }
services=(webserver scheduler history)
declare -A pids=() action=()
# All preflight checks before starting anything, including untracked services.
for service in "${services[@]}"; do
  pid="$(read_pid "$service" || true)"
  if [[ -n "$pid" ]] && live "$pid"; then
    owned "$service" "$pid" || fail "PID $pid recorded for $service is not a verified offline project service. Inspect before restarting."
    pids[$service]="$pid"; action[$service]=reuse
  else
    action[$service]=start
    case "$service" in
      webserver) if port_used 8080; then fail 'Port 8080 is occupied by an untracked process.'; fi;;
      history) if port_used 18080; then fail 'Port 18080 is occupied by an untracked process.'; fi;;
      scheduler) if pgrep -u "$(id -u)" -f '^([^ ]*/python[0-9.]* )?([^ ]*/)?airflow scheduler( |$)' >/dev/null; then fail 'An untracked scheduler is running; refusing a duplicate.'; fi;;
    esac
  fi
done
stamp="$(date +%Y%m%d-%H%M%S)-$$"
for service in "${services[@]}"; do
  if [[ "${action[$service]}" == reuse ]]; then
    echo "REUSED: $service PID=${pids[$service]} (offline environment verified)"
    continue
  fi
  logfile="$logdir/$service-$stamp.log"
  nohup bash scripts/start_dashboard.sh "$service" </dev/null >"$logfile" 2>&1 9>&- &
  pid=$!
  pids[$service]="$pid"
  printf '%s\n' "$pid" > "$logdir/$service.pid"
  printf '%s\n' "$logfile" > "$logdir/$service.logpath"
  echo "STARTED: $service PID=$pid LOG=$logfile"
done
show_log() { local path; path="$(cat "$logdir/$1.logpath" 2>/dev/null || true)"; [[ -n "$path" && -f "$path" ]] && tail -n 20 "$path" || true; }
ready=0
for ((i=0; i<90; i++)); do
  for service in "${services[@]}"; do
    if ! live "${pids[$service]}"; then show_log "$service"; fail "$service exited. Other services may still be running."; fi
  done
  if curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:8080/health >/dev/null 2>&1 && curl --noproxy '*' -fsS --max-time 2 http://127.0.0.1:18080/api/v1/applications >/dev/null 2>&1; then ready=1; break; fi
  sleep 2
done
if [[ "$ready" != 1 ]]; then for service in "${services[@]}"; do show_log "$service"; done; fail 'Dashboard HTTP readiness not confirmed; services may still be running.'; fi
echo 'PASS: Airflow and Spark History HTTP endpoints.'
for service in "${services[@]}"; do
  owned "$service" "${pids[$service]}" || fail "Could not verify $service process identity/offline environment."
done
echo 'PASS: All three service processes have the expected offline environment.'
if timeout 15 airflow jobs check --job-type SchedulerJob --local; then
  echo 'PASS: Scheduler heartbeat.'
else
  echo 'WARNING: Scheduler heartbeat not confirmed; it may be executing a task. Verify after the DAG finishes.'
fi
# VS Code is already provisioned in WSL. No extensions/server install is requested.
if command -v code >/dev/null 2>&1; then
  if timeout 30 code --reuse-window "$PROJECT" 9>&-; then echo 'REQUESTED: VS Code WSL project window (confirm visually).'; else echo 'WARNING: VS Code did not open automatically. Run code .'; fi
else
  echo 'WARNING: VS Code CLI not on PATH. Open the existing WSL project manually.'
fi
# WSL interop: open loopback URLs in the Windows default browser, never start a new distro.
if command -v powershell.exe >/dev/null 2>&1; then
  if timeout 20 powershell.exe -NoProfile -NonInteractive -Command "Start-Process 'http://localhost:8080'; Start-Process 'http://localhost:18080'" 9>&-; then echo 'REQUESTED: Windows browser dashboard tabs.'; else echo 'WARNING: Open dashboard URLs manually.'; fi
fi
echo 'Airflow: http://localhost:8080'
echo 'Spark History: http://localhost:18080'
echo 'PASS: Offline/cache-only launcher ready (UI readiness verified inside Ubuntu).'
echo 'No manual DAG trigger issued. An unpaused DAG may run on its own schedule.'
echo 'Keep Ubuntu running. Logs: '"$logdir"
echo 'Actual disconnected-network execution must be verified with a NEW successful DAG run.'
