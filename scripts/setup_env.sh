#!/usr/bin/env bash
# Create the two virtual environments used by this project.
# Spark + notebook + tests in .venv ; Airflow in .venv-airflow.
set -euo pipefail

echo "==> Creating Spark venv (.venv)"
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt

echo "==> Creating Airflow venv (.venv-airflow)"
python3 -m venv .venv-airflow
.venv-airflow/bin/pip install --upgrade pip
.venv-airflow/bin/pip install "apache-airflow==2.10.5" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
.venv-airflow/bin/pip install "pytest==8.3.3"

echo "==> Verifying"
.venv/bin/python -c "import pyspark; print('pyspark', pyspark.__version__)"
.venv/bin/python -m pip check
.venv-airflow/bin/airflow version
echo "==> Done. Ensure Java 17 is installed (or: .venv/bin/pip install jdk4py==17.0.9.2)."
