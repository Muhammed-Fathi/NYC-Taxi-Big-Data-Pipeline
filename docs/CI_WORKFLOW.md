# CI Workflow (GitHub Actions)

A lightweight CI workflow is provided below. **GitHub requires the `workflows`
permission to push files under `.github/workflows/`, which the Arena automation
app does not have.** The repository owner should create the file
`.github/workflows/ci.yml` with the content below (the owner has the required
permission).

> CI is not claimed as passing on GitHub Actions in this report. Local tests pass
> (see `docs/VERIFICATION_REPORT.md`). The workflow below reproduces the same
> checks on push/PR.

## What the workflow checks

* Installs Python 3.11 + Java 17 (Temurin).
* Installs the Spark venv from `requirements.txt`.
* `python -m compileall` syntax check on `src tests scripts dags`.
* Generates the synthetic fixture (no large official download per run).
* Runs `pytest -m "not integration and not slow"` (unit + notebook + environment).
* Runs `pip check`.
* A separate job installs Airflow and runs `tests/test_airflow_dag.py`.

The heavy end-to-end integration test (`-m integration`) and real-dataset runs
are intentionally excluded from CI (per the project spec: avoid large dataset
downloads on every run); they are verified locally.

## `.github/workflows/ci.yml`

```yaml
name: CI

on:
  push:
    branches: [main, "arena/**"]
  pull_request:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    env:
      NYC_TAXI_USE_FIXTURE: "1"
      NYC_TAXI_MODE: "DEMO"
    steps:
      - uses: actions/checkout@v4
      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - name: Install Java 17
        uses: actions/setup-java@v4
        with:
          distribution: "temurin"
          java-version: "17"
      - name: Install Spark + notebook + test dependencies
        run: |
          python -m venv .venv
          .venv/bin/pip install --upgrade pip
          .venv/bin/pip install -r requirements.txt
      - name: Python syntax check
        run: .venv/bin/python -m compileall -q src tests scripts dags
      - name: Generate synthetic fixture
        run: .venv/bin/python -m src.fixture_data --rows-jan 3000 --rows-feb 1500 --rows-mar 900
      - name: Unit + notebook + environment tests
        run: .venv/bin/pytest -m "not integration and not slow"
      - name: pip check
        run: .venv/bin/python -m pip check

  airflow:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Set up Python 3.11
        uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - name: Install Airflow + pytest
        run: |
          python -m venv .venv-airflow
          .venv-airflow/bin/pip install "apache-airflow==2.10.5" \
            --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
          .venv-airflow/bin/pip install "pytest==8.3.3"
      - name: Airflow DAG tests
        env:
          AIRFLOW__CORE__DAGS_FOLDER: ${{ github.workspace }}/dags
          AIRFLOW__CORE__LOAD_EXAMPLES: "False"
          NYC_TAXI_USE_FIXTURE: "1"
        run: .venv-airflow/bin/pytest tests/test_airflow_dag.py
```
