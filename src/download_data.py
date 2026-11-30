"""Official NYC TLC dataset download, validation, and DEMO-subset preparation.

Usage::

    python -m src.download_data --mode DEMO     # official subset (recommended)
    python -m src.download_data --mode FULL     # complete official datasets

What this script does
---------------------
1. Downloads the official Yellow Taxi Parquet files (Jan/Feb/Mar 2024) and the
   Taxi Zone lookup CSV from ``https://d37ci6vzurychx.cloudfront.net``.
2. Records exact file sizes and SHA-256 checksums.
3. Validates each Parquet file (required columns + row count via metadata).
4. In DEMO mode, writes a reproducible subset (Spark sample with a fixed seed)
   to ``data/demo/`` while preserving the per-month chronological span.
5. Writes provenance (sizes, checksums, row counts, schema) to
   ``outputs/reports/dataset_provenance.json``.

If the official host cannot be reached (e.g. inside a restricted sandbox), the
exact network error is recorded in the provenance file and the script exits
non-zero with a clear message — it never silently substitutes other data.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import tempfile
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src import config

USER_AGENT = "NYC-Taxi-Big-Data-Pipeline/1.0 (university project; contact via repo)"


class DownloadError(RuntimeError):
    """Raised when an official file cannot be downloaded or validated."""


# Expected column types for the official Yellow Taxi Parquet schema (R3-06).
# Keys are pyarrow type names; the validator checks that each required column
# has a compatible type (not just that the name exists).
EXPECTED_COLUMN_TYPES = {
    "VendorID": ("int32", "int64", "long"),
    "tpep_pickup_datetime": ("timestamp",),
    "tpep_dropoff_datetime": ("timestamp",),
    "passenger_count": ("double", "float", "int32", "int64", "long"),
    "trip_distance": ("double", "float", "int32", "int64", "long"),
    "RatecodeID": ("double", "float", "int32", "int64", "long"),
    "store_and_fwd_flag": ("string", "large_string"),
    "PULocationID": ("int32", "int64", "long"),
    "DOLocationID": ("int32", "int64", "long"),
    "payment_type": ("int32", "int64", "long"),
    "fare_amount": ("double", "float", "int32", "int64", "long"),
    "extra": ("double", "float", "int32", "int64", "long"),
    "mta_tax": ("double", "float", "int32", "int64", "long"),
    "tip_amount": ("double", "float", "int32", "int64", "long"),
    "tolls_amount": ("double", "float", "int32", "int64", "long"),
    "improvement_surcharge": ("double", "float", "int32", "int64", "long"),
    "total_amount": ("double", "float", "int32", "int64", "long"),
    "congestion_surcharge": ("double", "float", "int32", "int64", "long"),
    "Airport_fee": ("double", "float", "int32", "int64", "long"),
}


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without network)
# ---------------------------------------------------------------------------
def compute_sha256(path: str | Path, chunk_size: int = 1 << 20) -> str:
    """Return the lowercase hex SHA-256 of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            h.update(chunk)
    return h.hexdigest()


def file_size(path: str | Path) -> int:
    return Path(path).stat().st_size


def validate_zones(path: str | Path) -> dict[str, Any]:
    """Validate the Taxi Zone lookup CSV: required columns + unique LocationID keys.

    Required columns: LocationID, Borough, Zone, service_zone. LocationID must be
    a positive integer and unique (a primary key) so joins are well-defined.
    """
    import csv

    required = {"LocationID", "Borough", "Zone", "service_zone"}
    seen_ids: set[int] = set()
    rows = 0
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        header = set(reader.fieldnames or [])
        missing = sorted(required - header)
        if missing:
            raise DownloadError(f"{path}: zone lookup missing columns: {missing}")
        for r in reader:
            rows += 1
            try:
                lid = int(r["LocationID"])
            except (ValueError, TypeError):
                raise DownloadError(f"{path}: non-integer LocationID: {r['LocationID']!r}")
            if lid in seen_ids:
                raise DownloadError(f"{path}: duplicate LocationID: {lid}")
            seen_ids.add(lid)
    return {
        "columns": sorted(header),
        "row_count": rows,
        "unique_location_ids": len(seen_ids),
        "min_location_id": min(seen_ids) if seen_ids else None,
        "max_location_id": max(seen_ids) if seen_ids else None,
    }


def _parquet_file_or_dataset(path):
    """Open a Parquet path that may be a single file OR a Spark-written directory.

    Returns ``(column_names, num_rows, num_row_groups, schema_types)`` where
    ``schema_types`` maps column name → pyarrow type name string. For directories
    (Spark-written Parquet), iterates the part files and sums metadata (no data
    scan). Robust across pyarrow versions."""
    import pyarrow.parquet as pq

    p = Path(path)
    if p.is_dir():
        files = sorted(p.glob("*.parquet"))
        if not files:
            raise DownloadError(f"{path}: empty parquet directory")
        first = pq.ParquetFile(files[0])
        names = set(first.schema_arrow.names)
        schema_types = {f.name: str(f.type) for f in first.schema_arrow}
        num_rows = 0
        row_groups = 0
        for f in files:
            pf = pq.ParquetFile(f)
            num_rows += pf.metadata.num_rows
            row_groups += pf.metadata.num_row_groups
        return names, num_rows, row_groups, schema_types
    else:
        pf = pq.ParquetFile(p)
        schema_types = {f.name: str(f.type) for f in pf.schema_arrow}
        return set(pf.schema_arrow.names), pf.metadata.num_rows, pf.metadata.num_row_groups, schema_types


def validate_parquet(path: str | Path) -> dict[str, Any]:
    """Validate a Yellow Taxi Parquet file OR directory: required columns +
    column TYPES + row count (R3-06). Uses Parquet metadata (no full scan) for
    efficiency. Handles both single-file downloads (official raw) and
    Spark-written Parquet directories (DEMO subsets)."""
    names, num_rows, row_groups, schema_types = _parquet_file_or_dataset(path)
    missing = sorted(set(config.REQUIRED_COLUMNS) - names)
    if missing:
        raise DownloadError(f"{path}: missing required columns: {missing}")
    # Check column types (R3-06: not just names).
    type_errors = []
    for col, expected_types in EXPECTED_COLUMN_TYPES.items():
        actual = schema_types.get(col, "")
        # Check if the actual type starts with any of the expected type prefixes.
        if actual and not any(actual.startswith(t) for t in expected_types):
            type_errors.append(f"{col}: expected {expected_types}, got {actual}")
    if type_errors:
        raise DownloadError(f"{path}: column type mismatches: {'; '.join(type_errors)}")
    return {
        "path": str(path),
        "columns": sorted(names),
        "num_rows": num_rows,
        "row_groups": row_groups,
        "is_directory": Path(path).is_dir(),
    }


def make_demo_subset(src_path: str | Path, dest_path: str | Path,
                     n_rows: int, seed: int = config.RANDOM_SEED,
                     spark=None) -> dict[str, Any]:
    """Write a reproducible, representative DEMO subset of a Parquet file.

    Method (review finding BD-07): a **uniform deterministic random sample** via
    ``orderBy(F.rand(seed)).limit(n_rows)``. Ordering by a seeded random value
    and taking the first ``n_rows`` is a uniform random sample of exactly
    ``n_rows`` rows — unbiased toward any timestamp, so the subset preserves the
    full per-month temporal span (important for the chronological train/validation
    split inside January). Spark optimises ``orderBy(...).limit(n)`` as a
    distributed top-N (no full shuffle), so this is efficient even on the full
    dataset. The previous ``orderBy(pickup_datetime).limit(n)`` biased the subset
    toward early timestamps; ``sample().limit(n)`` is also biased when the source
    is positionally ordered. ``orderBy(rand).limit`` avoids both.

    If ``spark`` is None a temporary session is created and stopped; otherwise
    the caller's session is reused (not stopped) — used by tests.
    """
    from pyspark.sql import functions as F

    own_spark = spark is None
    if own_spark:
        from src.config import get_spark
        spark = get_spark("NYC_Taxi_Download", mode="DEMO", enable_ui=False)
    try:
        df = spark.read.parquet(str(src_path))
        total = df.count()
        # Uniform random sample: orderBy(rand(seed)) then limit (distributed top-N).
        sampled = df.orderBy(F.rand(seed)).limit(n_rows)
        dest_path = Path(dest_path)
        if dest_path.exists():
            shutil.rmtree(dest_path)
        sampled.write.mode("overwrite").parquet(str(dest_path))
        written_df = spark.read.parquet(str(dest_path))
        written = written_df.count()
        span = written_df.agg(
            F.min("tpep_pickup_datetime").alias("mn"),
            F.max("tpep_pickup_datetime").alias("mx"),
        ).first()
        return {
            "rows": written,
            "min_pickup": str(span["mn"]) if span and span["mn"] else None,
            "max_pickup": str(span["mx"]) if span and span["mx"] else None,
            "source_rows": total,
        }
    finally:
        if own_spark:
            spark.stop()


# ---------------------------------------------------------------------------
# Network download
# ---------------------------------------------------------------------------
def download_file(url: str, dest: str | Path, timeout: int = 60) -> Path:
    """Download ``url`` to ``dest`` atomically; return the final path.

    Raises DownloadError on any network or HTTP error.
    """
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status != 200:
                raise DownloadError(f"HTTP {resp.status} for {url}")
            with open(tmp, "wb") as out:
                shutil.copyfileobj(resp, out, length=1 << 20)
        tmp.replace(dest)  # atomic on the same filesystem
        return dest
    except urllib.error.URLError as e:
        raise DownloadError(
            f"Could not download {url}\n  reason: {e.reason}\n"
            f"  The official NYC TLC host may be unreachable from this environment."
        ) from e
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def require_cached_file(path: str | Path) -> Path:
    """Use an existing nonempty raw file; never fetch or substitute in offline mode."""
    path = Path(path)
    if not path.is_file() or path.stat().st_size == 0:
        raise DownloadError(f"Offline mode: missing or empty official cache: {path}")
    return path


def _provenance_stub() -> dict[str, Any]:
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "official_source": config.YELLOW_BASE,
        "data_source": config.data_source_label(),
        "mode": config.data_mode(),
        "datasets": {},
        "zones": {},
        "blocked": False,
        "blocker": None,
    }


def download_all(mode: str, *, offline: bool = False) -> dict[str, Any]:
    """Download + validate all datasets for the given mode; return provenance."""
    config.ensure_dirs()
    os.environ["NYC_TAXI_MODE"] = mode.upper()
    prov = _provenance_stub()
    prov["acquisition"] = "local_cache" if offline else "network_download"
    config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    blocker: str | None = None
    for month_key, meta in config.DATASETS.items():
        url, filename = meta["url"], meta["filename"]
        dest = config.RAW_DIR / filename
        entry: dict[str, Any] = {
            "month": meta["month"], "role": meta["role"], "url": url,
            "status": "pending",
        }
        stage = "download"
        try:
            print(f"[download] {meta['month']} <- {url}")
            if offline:
                stage = "local_cache"
                require_cached_file(dest)
                print(f"[offline] using cached official input: {dest}")
            else:
                download_file(url, dest)
            stage = "validation"
            sha = compute_sha256(dest)
            entry.update({
                "path": str(dest), "size_bytes": file_size(dest), "sha256": sha,
            })
            info = validate_parquet(dest)
            entry.update({
                "status": "ok",
                "path": str(dest),
                "size_bytes": file_size(dest),
                "sha256": sha,
                "row_count": info["num_rows"],
                "row_groups": info["row_groups"],
                "columns": info["columns"],
            })
            print(f"[download]   OK  {entry['row_count']:,} rows, "
                  f"{entry['size_bytes']:,} bytes, sha256={sha[:16]}…")
            if mode.upper() == "DEMO":
                stage = "demo_subset"
                demo_dest = config.DEMO_DIR / filename.replace(".parquet", "_demo.parquet")
                demo_info = make_demo_subset(dest, demo_dest, config.DEMO_SAMPLE_ROWS)
                entry["demo_subset_path"] = str(demo_dest)
                entry["demo_subset_rows"] = demo_info["rows"]
                entry["demo_subset_min_pickup"] = demo_info["min_pickup"]
                entry["demo_subset_max_pickup"] = demo_info["max_pickup"]
                print(f"[download]   DEMO subset: {demo_info['rows']:,} rows "
                      f"({demo_info['min_pickup']} -> {demo_info['max_pickup']})")
        except DownloadError as e:
            entry.update({"status": "blocked", "failure_stage": stage, "error": str(e)})
            blocker = str(e)
            print(f"[download]   BLOCKED: {e}", file=sys.stderr)
        prov["datasets"][month_key] = entry

    # Taxi zone lookup
    zones_entry: dict[str, Any] = {"url": config.ZONES_URL, "status": "pending"}
    stage = "download"
    try:
        print(f"[download] taxi zone lookup <- {config.ZONES_URL}")
        if offline:
            stage = "local_cache"
            require_cached_file(config.ZONES_PATH)
            print(f"[offline] using cached official input: {config.ZONES_PATH}")
        else:
            download_file(config.ZONES_URL, config.ZONES_PATH)
        zones_entry.update({
            "status": "ok", "path": str(config.ZONES_PATH),
            "size_bytes": file_size(config.ZONES_PATH),
            "sha256": compute_sha256(config.ZONES_PATH),
        })
        stage = "validation"
        zones_entry.update(validate_zones(config.ZONES_PATH))
        print(f"[download]   OK zones ({zones_entry['size_bytes']:,} bytes, "
              f"{zones_entry['row_count']} rows, "
              f"{zones_entry['unique_location_ids']} unique location IDs)")
    except DownloadError as e:
        zones_entry.update({"status": "blocked", "failure_stage": stage, "error": str(e)})
        if blocker is None:
            blocker = str(e)
        print(f"[download]   BLOCKED: {e}", file=sys.stderr)
    prov["zones"] = zones_entry

    if blocker:
        prov["blocked"] = True
        prov["blocker"] = blocker

    with open(config.DATASET_PROVENANCE_PATH, "w") as f:
        json.dump(prov, f, indent=2)
    print(f"[download] provenance -> {config.DATASET_PROVENANCE_PATH}")

    if blocker:
        print(
            "\n[download] Official dataset preparation failed. "
            "See the per-file failure_stage and error in the provenance report. "
            "No synthetic data was substituted.",
            file=sys.stderr,
        )
    return prov


def main() -> int:
    parser = argparse.ArgumentParser(description="Download + validate official NYC TLC data.")
    parser.add_argument("--mode", choices=["DEMO", "FULL"], default="DEMO")
    parser.add_argument("--offline", action="store_true",
                        default=os.environ.get("NYC_TAXI_OFFLINE", "0") == "1",
                        help="Use existing official raw files; never contact the network.")
    args = parser.parse_args()
    prov = download_all(args.mode, offline=args.offline)
    return 1 if prov.get("blocked") else 0


if __name__ == "__main__":
    raise SystemExit(main())
