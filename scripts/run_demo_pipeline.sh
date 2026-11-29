#!/usr/bin/env bash
# Run the full DEMO pipeline end-to-end.
#
# Official NYC TLC data is the DEFAULT source. If the official files are not
# present, this script attempts to download them. If the download fails (no
# internet), the script FAILS with a clear message — it does NOT silently
# switch to the synthetic fixture (review finding BD-03, R3-06).
#
# To run on the synthetic test fixture (NOT official data) for automated tests
# or a sandbox without internet, explicitly opt in:
#     NYC_TAXI_USE_FIXTURE=1 bash scripts/run_demo_pipeline.sh
set -euo pipefail
export NYC_TAXI_MODE="${NYC_TAXI_MODE:-DEMO}"

# 1. Ensure data is available using the same source/mode-aware validation as
#    config.input_files_present() (R3-06: checks ALL required months + zones,
#    not just January; handles Spark-written Parquet directories).
check_inputs() {
  .venv/bin/python -c "
from src import config
present = config.input_files_present()
if present:
    print('OK')
else:
    print('MISSING')
"
}

if [ "${NYC_TAXI_USE_FIXTURE:-0}" = "1" ]; then
  echo "==> NYC_TAXI_USE_FIXTURE=1 — using SYNTHETIC test fixture (not official data)."
  if [ "$(check_inputs)" != "OK" ]; then
    .venv/bin/python -m src.fixture_data
  fi
elif [ "$(check_inputs)" != "OK" ]; then
  echo "==> Official data not present; attempting download (${NYC_TAXI_MODE})…"
  if ! .venv/bin/python -m src.download_data --mode "${NYC_TAXI_MODE}"; then
    echo "ERROR: official NYC TLC download failed (no internet / host unreachable)." >&2
    echo "       For automated tests or a sandbox, explicitly opt into the synthetic" >&2
    echo "       fixture with: NYC_TAXI_USE_FIXTURE=1 bash scripts/run_demo_pipeline.sh" >&2
    exit 1
  fi
fi

echo "==> Active data source:"
.venv/bin/python -c "from src import config; print('   ', config.data_source_label())"

echo "==> Batch processing"
.venv/bin/python -m src.batch_processing
echo "==> ML training & evaluation"
.venv/bin/python -m src.machine_learning
echo "==> Streaming inference"
.venv/bin/python -m src.streaming --max-batches 3 --drain-timeout 120
echo "==> Validation"
.venv/bin/python -m src.validate_outputs
echo "==> Pipeline complete. See outputs/reports/validation_report.json"
