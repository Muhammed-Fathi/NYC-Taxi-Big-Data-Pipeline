# Source from Bash; use a dedicated local DEMO database by default.
# No database initialization or DAG activation takes place here.
PROJECT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
export PROJECT
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.airflow-nyc-taxi-official}"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1
export AIRFLOW__WEBSERVER__WORKERS=1
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export SPARK_LOCAL_IP=127.0.0.1
export NYC_TAXI_SPARK_PYTHON="$PROJECT/.venv/bin/python"
export NYC_TAXI_MODE="${NYC_TAXI_MODE:-DEMO}"
export NYC_TAXI_USE_FIXTURE="${NYC_TAXI_USE_FIXTURE:-0}"
export NYC_TAXI_STREAM_BATCHES="${NYC_TAXI_STREAM_BATCHES:-8}"
export NYC_TAXI_STREAM_DRAIN_TIMEOUT="${NYC_TAXI_STREAM_DRAIN_TIMEOUT:-180}"
unset PYSPARK_PYTHON PYSPARK_DRIVER_PYTHON
export PATH="$PROJECT/.venv-airflow/bin:$JAVA_HOME/bin:$PATH"
hash -r
