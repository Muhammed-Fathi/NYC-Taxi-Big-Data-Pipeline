"""Central configuration for the NYC Taxi Intelligence pipeline.

This module is the single source of truth for:

* repository paths (data, outputs, models, streaming),
* execution modes (DEMO / FULL) and the synthetic-fixture switch,
* official NYC TLC dataset URLs and the yellow-trip schema,
* data-cleaning thresholds,
* chronological ML split boundaries,
* Java + Spark session bootstrap.

The notebook, the Airflow DAG, and the test suite all import from here so the
core configuration is never duplicated.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Optional

# ---------------------------------------------------------------------------
# Repository paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"           # official downloaded full parquet + zones
DEMO_DIR = DATA_DIR / "demo"         # official DEMO subset parquet
FIXTURE_DIR = DATA_DIR / "fixtures"  # SYNTHETIC test fixture (NOT official data)

ZONES_FILENAME = "taxi_zone_lookup.csv"
ZONES_PATH = RAW_DIR / ZONES_FILENAME

OUTPUTS_DIR = PROJECT_ROOT / "outputs"
CLEANED_DIR = OUTPUTS_DIR / "cleaned"
REPORTS_DIR = OUTPUTS_DIR / "reports"
ANALYSIS_DIR = OUTPUTS_DIR / "analysis"
SPARK_EVENTS_DIR = OUTPUTS_DIR / "spark-events"

MODELS_DIR = PROJECT_ROOT / "models"
MODEL_PATH = MODELS_DIR / "trip_duration_model"
METRICS_PATH = REPORTS_DIR / "ml_metrics.json"
DATA_QUALITY_PATH = REPORTS_DIR / "data_quality_report.json"
DATASET_PROVENANCE_PATH = REPORTS_DIR / "dataset_provenance.json"
VALIDATION_REPORT_PATH = REPORTS_DIR / "validation_report.json"
VALIDATION_REPORT_MD = REPORTS_DIR / "validation_report.md"

STREAMING_DIR = OUTPUTS_DIR / "streaming"
EVENTS_DIR = STREAMING_DIR / "events"
STAGING_DIR = STREAMING_DIR / "staging"      # temp event files (outside watched dir)
CHECKPOINT_DIR = STREAMING_DIR / "checkpoints"
STREAM_OUTPUT_DIR = STREAMING_DIR / "output"
STREAM_PROGRESS_PATH = REPORTS_DIR / "streaming_progress.json"
REPLAY_STATE_PATH = STREAMING_DIR / "replay_state.json"
MANIFEST_PATH = REPORTS_DIR / "run_manifest.json"

# ---------------------------------------------------------------------------
# Execution mode
# ---------------------------------------------------------------------------
RANDOM_SEED = 42


def data_mode() -> str:
    """Return 'DEMO' or 'FULL' (env NYC_TAXI_MODE, default DEMO)."""
    return os.environ.get("NYC_TAXI_MODE", "DEMO").upper()


def use_fixture() -> bool:
    """When True the pipeline reads the synthetic TEST fixture instead of the
    official dataset.

    This is intended ONLY for automated tests and for sandbox environments
    where the official NYC TLC host (``d37ci6vzurychx.cloudfront.net``) cannot
    be reached. The fixture mimics the official schema but is **not** official
    data and must never be used to claim official NYC Taxi statistics.
    """
    return os.environ.get("NYC_TAXI_USE_FIXTURE", "0") in {"1", "true", "True", "yes", "YES"}


def data_source_label() -> str:
    """Human-readable label of the active data source (for logs/reports)."""
    if use_fixture():
        return "SYNTHETIC TEST FIXTURE (not official NYC TLC data)"
    return f"official NYC TLC Yellow Taxi — {data_mode()} mode"


# ---------------------------------------------------------------------------
# Official NYC TLC dataset sources
# ---------------------------------------------------------------------------
YELLOW_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

DATASETS = {
    "2024-01": {
        "url": f"{YELLOW_BASE}/yellow_tripdata_2024-01.parquet",
        "filename": "yellow_tripdata_2024-01.parquet",
        "month": "January 2024",
        "role": "batch analysis + ML train/validation (chronological split)",
    },
    "2024-02": {
        "url": f"{YELLOW_BASE}/yellow_tripdata_2024-02.parquet",
        "filename": "yellow_tripdata_2024-02.parquet",
        "month": "February 2024",
        "role": "ML final test set (untouched until model selection)",
    },
    "2024-03": {
        "url": f"{YELLOW_BASE}/yellow_tripdata_2024-03.parquet",
        "filename": "yellow_tripdata_2024-03.parquet",
        "month": "March 2024",
        "role": "real-time historical event replay (streaming)",
    },
}

DEMO_SAMPLE_ROWS = 100_000  # rows per month for the official DEMO subset

# ---------------------------------------------------------------------------
# Yellow Taxi schema (2024 Parquet format) — column descriptions
# Source: TLC data dictionary (link above).
# ---------------------------------------------------------------------------
YELLOW_SCHEMA_DESCRIPTION = {
    "VendorID": "Provider that issued the record (1=Creative Mobile, 2=VeriFone).",
    "tpep_pickup_datetime": "Pickup timestamp.",
    "tpep_dropoff_datetime": "Drop-off timestamp.",
    "passenger_count": "Number of passengers (driver-entered).",
    "trip_distance": "Trip distance in miles (taximeter).",
    "RatecodeID": "Final rate code (1=Standard, 2=JFK, 3=Newark, 4=Nassau/Westchester, 5=Negotiated, 6=Group, 99=Unknown).",
    "store_and_fwd_flag": "Y if the trip was held in vehicle memory before sending to the vendor.",
    "PULocationID": "TLC Taxi Zone in which the taximeter was engaged (pickup).",
    "DOLocationID": "TLC Taxi Zone in which the taximeter was disengaged (drop-off).",
    "payment_type": "1=Credit, 2=Cash, 3=No charge, 4=Dispute, 5=Unknown, 6=Voided.",
    "fare_amount": "Time-and-distance fare charged by the meter.",
    "extra": "Misc extras and surcharges.",
    "mta_tax": "MTA tax ($0.50).",
    "tip_amount": "Tip amount (credit card only; cash tips not recorded).",
    "tolls_amount": "Tolls paid.",
    "improvement_surcharge": "$0.30 improvement surcharge.",
    "total_amount": "Total charged to the passenger (fare+extras+tip+tolls+tax).",
    "congestion_surcharge": "Congestion surcharge.",
    "Airport_fee": "Airport access fee.",
}

# Required columns used by the pipeline (subset of the official schema).
REQUIRED_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount",
    "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "Airport_fee",
]

# ---------------------------------------------------------------------------
# Data-cleaning thresholds (all decisions documented in batch_processing.py)
# ---------------------------------------------------------------------------
MIN_TRIP_DISTANCE = 0.1
MAX_TRIP_DISTANCE = 100.0
MIN_TRIP_DURATION_MIN = 1.0
MAX_TRIP_DURATION_MIN = 240.0  # 4 hours — implausible for a single taxi trip
MIN_PASSENGERS = 1
MAX_PASSENGERS = 6
MIN_FARE_AMOUNT = -50.0   # negative fares allowed up to this magnitude (refunds/adjustments)
MAX_FARE_AMOUNT = 1000.0
MAX_TOTAL_AMOUNT = 2000.0
VALID_RATECODEIDS = {1, 2, 3, 4, 5, 6, 99}
VALID_PAYMENT_TYPES = {0, 1, 2, 3, 4, 5, 6}
LOCATION_ID_MIN, LOCATION_ID_MAX = 1, 263  # valid TLC Taxi Zone IDs (2024)
TRAIN_MONTH = "2024-01"          # January: train + validation
TEST_MONTH = "2024-02"           # February: final test
STREAM_MONTH = "2024-03"         # March: streaming replay

# Chronological split inside January.
#   Training:    pickup_date <  TRAIN_SPLIT_DATE   (i.e. January 1–15)
#   Validation:  pickup_date >= TRAIN_SPLIT_DATE   (i.e. January 16–31)
# The boundary is exclusive on the train side so January 16 is ALWAYS in
# validation (see review finding BD-06). January 15 -> train, January 16 ->
# validation, January 31 -> validation.
TRAIN_SPLIT_DATE = "2024-01-16"

# Minimum records for a route to be considered in route-level comparisons
ROUTE_MIN_RECORDS = 50

# ---------------------------------------------------------------------------
# Streaming configuration
# ---------------------------------------------------------------------------
EVENT_BATCH_SIZE = 200           # events published per producer batch
EVENT_INTERVAL_SEC = 1.0         # seconds between producer batches — gradual
                                 # publication so the streaming source sees files
                                 # arrive one at a time (genuine micro-batch
                                 # execution with maxFilesPerTrigger=1). The drain
                                 # verifies completion against the expected valid
                                 # count, so a non-zero interval is reliable.
EVENT_MAX_BATCHES = 10           # bounded demonstration run (None = all March)
STREAM_WATERMARK_MIN = 30        # watermark latency for windowed aggregates
STREAM_AGG_WINDOW_MIN = 15       # tumbling window for demand aggregation

# ---------------------------------------------------------------------------
# Java + Spark bootstrap
# ---------------------------------------------------------------------------
def configure_java() -> Optional[str]:
    """Ensure JAVA_HOME is set and java is on PATH.

    Resolution order:
    1. Existing JAVA_HOME env var.
    2. The ``jdk4py`` package (bundles Java 17) if importable — convenience for
       environments without a system JDK.
    3. Assume ``java`` is already on PATH.
    """
    java_home = os.environ.get("JAVA_HOME")
    if not java_home:
        try:
            import jdk4py  # type: ignore

            java_home = str(jdk4py.JAVA_HOME)
            os.environ["JAVA_HOME"] = java_home
        except ImportError:
            java_home = None
    if java_home:
        bin_dir = str(Path(java_home) / "bin")
        path = os.environ.get("PATH", "")
        if bin_dir not in path:
            os.environ["PATH"] = bin_dir + os.pathsep + path
    # Spark binds SPARK_LOCAL_IP to avoid the loopback warning in containers.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    return java_home


def configure_spark_python() -> None:
    """Use the current interpreter for local Spark workers by default.

    Preserve explicit PySpark environment overrides; do not resolve the venv
    symlink, since the venv supplies the project dependencies.
    Call before constructing the SparkContext.
    """
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


def get_spark(app_name: str = "NYC_Taxi_Intelligence",
              mode: Optional[str] = None,
              enable_ui: bool = True) -> "SparkSession":  # type: ignore[name-defined]
    """Create (or fetch) a configured local SparkSession.

    Parameters
    ----------
    app_name: Spark application name.
    mode: 'DEMO' or 'FULL' (defaults to ``data_mode()``).
    enable_ui: set False in tests to avoid port conflicts.
    """
    from pyspark.sql import SparkSession

    configure_java()
    configure_spark_python()
    mode = (mode or data_mode()).upper()

    builder = SparkSession.builder.appName(app_name)
    if mode == "FULL":
        builder = builder.master("local[*]").config("spark.sql.shuffle.partitions", "32")
    else:
        builder = builder.master("local[2]").config("spark.sql.shuffle.partitions", "8")

    builder = builder.config("spark.sql.session.timeZone", "UTC")
    builder = builder.config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    builder = builder.config("spark.driver.memory", "2g")
    builder = builder.config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
    builder = builder.config("spark.sql.adaptive.enabled", "true")

    if enable_ui:
        builder = builder.config("spark.ui.enabled", "true").config("spark.ui.port", "4040")
        # Persist event logs so Spark UI / history can be inspected after the run.
        SPARK_EVENTS_DIR.mkdir(parents=True, exist_ok=True)
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", str(SPARK_EVENTS_DIR))
        )
    else:
        builder = builder.config("spark.ui.enabled", "false")

    return builder.getOrCreate()


def ensure_dirs() -> None:
    """Create all output directories used by the pipeline."""
    for d in (
        DATA_DIR, RAW_DIR, DEMO_DIR, FIXTURE_DIR, OUTPUTS_DIR, CLEANED_DIR,
        REPORTS_DIR, ANALYSIS_DIR, SPARK_EVENTS_DIR, MODELS_DIR, STREAMING_DIR,
        EVENTS_DIR, STAGING_DIR, CHECKPOINT_DIR, STREAM_OUTPUT_DIR,
    ):
        d.mkdir(parents=True, exist_ok=True)


def month_dir(month_key: str) -> Path:
    """Return the directory holding the dataset for a given month key."""
    return FIXTURE_DIR if use_fixture() else (DEMO_DIR if data_mode() == "DEMO" else RAW_DIR)


def month_parquet_path(month_key: str) -> Path:
    """Return the parquet path for a given month, accounting for mode/fixture."""
    base = month_dir(month_key)
    fname = DATASETS[month_key]["filename"]
    if use_fixture():
        return base / fname.replace(".parquet", "_fixture.parquet")
    if data_mode() == "DEMO":
        return base / fname.replace(".parquet", "_demo.parquet")
    return base / fname


def zones_path() -> Path:
    """Return the taxi-zone lookup path (fixture has its own copy)."""
    return FIXTURE_DIR / ZONES_FILENAME if use_fixture() else ZONES_PATH


def input_files_present() -> bool:
    """True if all three monthly Parquet files AND the zone lookup exist for the
    currently active source (fixture / demo / full)."""
    for month_key in DATASETS:
        if not month_parquet_path(month_key).exists():
            return False
    return zones_path().exists()


def assert_inputs_available() -> None:
    """Raise ``FileNotFoundError`` with a clear, actionable message if the input
    files for the active source are missing.

    Official data is the **default** source. The synthetic fixture is used ONLY
    when explicitly opted in via ``NYC_TAXI_USE_FIXTURE=1`` (review finding
    BD-03). This function never silently substitutes the fixture for official
    data.
    """
    if input_files_present():
        return
    if use_fixture():
        raise FileNotFoundError(
            f"Synthetic fixture inputs are missing under {FIXTURE_DIR}. "
            f"Run `python -m src.fixture_data` to generate them.")
    # Official data missing and fixture NOT opted in → fail clearly.
    missing = [m for m in DATASETS if not month_parquet_path(m).exists()]
    if not zones_path().exists():
        missing.append("taxi_zone_lookup.csv")
    raise FileNotFoundError(
        f"Official NYC TLC input files are missing: {missing}. "
        f"Run `python -m src.download_data --mode {data_mode()}` to download "
        f"them (requires internet). For automated tests or a sandbox without "
        f"internet, explicitly opt into the synthetic fixture with "
        f"`NYC_TAXI_USE_FIXTURE=1` (this is NOT official NYC Taxi data).")
