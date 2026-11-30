#!/usr/bin/env bash
# Return success for UI access only if the correct scheduler is healthy, or
# it has a live direct task child. A busy result is explicitly NOT health.
set -euo pipefail
parent_pattern='^([^ ]*/python[0-9.]* )?([^ ]*/)?airflow scheduler$'
task_pattern='^([^ ]*/python[0-9.]* )?([^ ]*/)?airflow tasks run nyc_taxi_pipeline( |$)'
mapfile -t parents < <(pgrep -u "$(id -u)" -f "$parent_pattern" || true)
if [[ ${#parents[@]} -ne 1 ]]; then
    echo "ERROR: expected one main scheduler, found ${#parents[@]}"
    exit 1
fi
pid=${parents[0]}
if ! tr '\0' '\n' < "/proc/$pid/environ" | grep -Fx 'NYC_TAXI_OFFLINE=1' >/dev/null; then
    echo 'ERROR: existing scheduler was not started with offline mode; restart it when idle.'
    exit 1
fi
if timeout 15s .venv-airflow/bin/airflow jobs check --job-type SchedulerJob --local >/dev/null 2>&1; then
    echo 'Scheduler heartbeat ready'
    exit 0
fi
if pgrep -u "$(id -u)" -P "$pid" -f "$task_pattern" >/dev/null; then
    echo 'WARNING: scheduler is busy with a live task; heartbeat is stale, not verified healthy.'
    echo 'Dashboard access allowed. Check health again after the run finishes.'
    exit 0
fi
echo 'ERROR: main scheduler has no fresh heartbeat and no matching live task.'
exit 1
