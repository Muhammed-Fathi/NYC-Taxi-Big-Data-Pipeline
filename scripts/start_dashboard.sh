#!/usr/bin/env bash
# Start exactly one foreground service. Use a separate terminal for each.
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/dashboard_env.sh"
cd "$PROJECT"
case "${1:-}" in
  scheduler|webserver)
    test -x "$PROJECT/.venv-airflow/bin/airflow"
    test "$(command -v airflow)" = "$PROJECT/.venv-airflow/bin/airflow"
    test -f "$AIRFLOW_HOME/airflow.db" || {
      echo "Initialize the local metadata DB first: source scripts/dashboard_env.sh; airflow db migrate" >&2
      exit 1
    }
    if [[ "$1" == scheduler ]]; then
      exec airflow scheduler
    fi
    exec airflow webserver --hostname 127.0.0.1 --port 8080 --workers 1
    ;;
  history)
    export SPARK_HOME
    SPARK_HOME="$("$PROJECT/.venv/bin/python" -c 'import pyspark; from pathlib import Path; print(Path(pyspark.__file__).parent)')"
    mkdir -p "$PROJECT/outputs/spark-events"
    export SPARK_HISTORY_OPTS="-Djava.net.preferIPv4Stack=true -Dspark.history.fs.logDirectory=file:$PROJECT/outputs/spark-events -Dspark.history.ui.port=18080 -Dspark.history.fs.cleaner.enabled=false"
    exec "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.history.HistoryServer
    ;;
  *)
    echo "Usage: bash scripts/start_dashboard.sh {scheduler|webserver|history}" >&2
    exit 2
    ;;
esac
