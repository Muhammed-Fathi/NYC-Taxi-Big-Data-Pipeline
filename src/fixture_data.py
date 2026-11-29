"""SYNTHETIC test-fixture generator for the NYC Taxi pipeline.

⚠️ DISCLAIMER
--------------
This module generates a **synthetic** dataset that mimics the official NYC TLC
Yellow Taxi schema. It is **NOT** official NYC Taxi data and must never be used
to claim official statistics. It exists only so that:

* the automated test suite can run without downloading the full dataset, and
* the pipeline can be executed end-to-end in a sandbox where the official NYC
  TLC host (``d37ci6vzurychx.cloudfront.net``) is not reachable.

Run locally with real data instead::

    python -m src.download_data --mode DEMO   # official data

The fixture deliberately injects ~5% invalid rows (bad timestamps, negative
distances, out-of-range location IDs, duplicates) so the cleaning logic is
genuinely exercised.
"""
from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from src import config

# Taxi zones: a small synthetic lookup. Real zone names are NOT fabricated
# here; the fixture uses clearly-synthetic labels so nobody mistakes them for
# official TLC zone names.
_BOROUGHS = ["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "EWR"]
_PAY_TYPES = [1, 1, 1, 2, 2, 2, 3, 4]  # weighted toward credit/cash
_RATECODES = [1, 1, 1, 1, 2, 3, 5, 99]
_VENDORS = [1, 2]


def _rand_pickup(rng: random.Random, year: int, month: int, day_max: int) -> datetime:
    day = rng.randint(1, day_max)
    hour = rng.randint(0, 23)
    minute = rng.randint(0, 59)
    second = rng.randint(0, 59)
    return datetime(year, month, day, hour, minute, second)


def generate_month(month_key: str, n_rows: int, seed: int) -> pd.DataFrame:
    """Generate a synthetic DataFrame for one month matching the official schema."""
    rng = random.Random(seed)
    year, month = (int(x) for x in month_key.split("-"))
    # days in month
    if month == 2:
        day_max = 29
    elif month in (4, 6, 9, 11):
        day_max = 30
    else:
        day_max = 31

    rows = []
    for i in range(n_rows):
        pickup = _rand_pickup(rng, year, month, day_max)
        hour = pickup.hour
        weekend = pickup.weekday() >= 5  # Sat/Sun; matches Spark dayofweek() weekend
        is_rush = hour in (7, 8, 9, 17, 18, 19)

        # Pre-trip attributes decided first (used by the learnable duration signal).
        pu = rng.randint(config.LOCATION_ID_MIN, config.LOCATION_ID_MAX)
        do = rng.randint(config.LOCATION_ID_MIN, config.LOCATION_ID_MAX)
        if rng.random() < 0.01:
            pu = rng.choice([0, 264, 999])              # invalid location
        if rng.random() < 0.01:
            do = rng.choice([0, 265, 998])

        passenger = rng.randint(1, 5)
        if rng.random() < 0.03:
            passenger = rng.choice([0, 8, 99])          # invalid passenger count
        if rng.random() < 0.02:
            passenger = None                            # missing

        # Trip duration with a LEARNABLE signal from pre-trip features
        # (route, rush hour, weekend, passenger count) plus noise. This lets the
        # Spark ML models beat the naive baseline — a sensible demonstration —
        # while remaining synthetic and honestly disclosed.
        route_factor = (abs(pu - do) % 25) * 1.2 + ((pu + do) % 100) / 10.0
        if rng.random() < 0.03:
            duration_min = rng.uniform(-10, 0)          # invalid: non-positive
        elif rng.random() < 0.02:
            duration_min = rng.uniform(300, 600)        # invalid: too long
        else:
            noise = rng.uniform(-8.0, 8.0)
            duration_min = (
                4.0
                + (15.0 if is_rush else 0.0)
                + route_factor
                + (-2.0 if weekend else 0.0)
                + (passenger or 1) * 0.8
                + noise
            )
            duration_min = max(1.0, duration_min)
        dropoff = pickup + timedelta(minutes=duration_min)

        # trip_distance is a POST-TRIP analytical field (NOT a model feature).
        distance = max(0.5, duration_min * rng.uniform(0.3, 0.6))
        if rng.random() < 0.02:
            distance = rng.uniform(-5, 0)               # invalid: negative
        elif rng.random() < 0.02:
            distance = rng.uniform(150, 500)            # invalid: too large

        fare = round(distance * rng.uniform(2.2, 3.0) + rng.uniform(2.5, 4.0), 2)
        if rng.random() < 0.01:
            fare = round(rng.uniform(-30, -1), 2)       # refund / adjustment (negative)
        elif rng.random() < 0.01:
            fare = round(rng.uniform(800, 1500), 2)     # implausible

        extra = round(rng.choice([0.0, 0.5, 1.0]), 2)
        mta_tax = 0.5
        tip = round(fare * rng.uniform(0.0, 0.25), 2) if rng.random() < 0.6 else 0.0
        tolls = round(rng.choice([0.0, 0.0, 0.0, 6.55, 9.5]), 2)
        improvement = 0.3
        congestion = round(rng.choice([0.0, 0.75, 2.5]), 2)
        airport_fee = round(rng.choice([0.0, 1.75]), 2)
        total = round(fare + extra + mta_tax + tip + tolls + improvement + congestion + airport_fee, 2)

        ratecode = rng.choice(_RATECODES)
        if rng.random() < 0.02:
            ratecode = None                             # missing RatecodeID

        rows.append({
            "VendorID": rng.choice(_VENDORS),
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": dropoff,
            "passenger_count": float(passenger) if passenger is not None else None,
            "trip_distance": float(distance),
            "RatecodeID": float(ratecode) if ratecode is not None else None,
            "store_and_fwd_flag": rng.choice(["N", "Y"]),
            "PULocationID": int(pu),
            "DOLocationID": int(do),
            "payment_type": rng.choice(_PAY_TYPES),
            "fare_amount": float(fare),
            "extra": float(extra),
            "mta_tax": float(mta_tax),
            "tip_amount": float(tip),
            "tolls_amount": float(tolls),
            "improvement_surcharge": float(improvement),
            "total_amount": float(total),
            "congestion_surcharge": float(congestion),
            "Airport_fee": float(airport_fee),
        })

    df = pd.DataFrame(rows, columns=config.REQUIRED_COLUMNS)

    # Inject a few exact duplicate rows to exercise duplicate handling.
    if len(df) > 10:
        dups = df.sample(n=min(10, len(df) // 50), random_state=seed).copy()
        df = pd.concat([df, dups], ignore_index=True)
    return df


def generate_zones() -> pd.DataFrame:
    """Synthetic taxi-zone lookup (clearly NOT official TLC zone names)."""
    rows = []
    for loc_id in range(config.LOCATION_ID_MIN, config.LOCATION_ID_MAX + 1):
        borough = _BOROUGHS[loc_id % len(_BOROUGHS)]
        rows.append({
            "LocationID": loc_id,
            "Borough": borough,
            "Zone": f"Fixture Zone {loc_id}",
            "service_zone": borough,
        })
    return pd.DataFrame(rows)


def write_fixture(rows_jan: int = 12000, rows_feb: int = 6000,
                  rows_mar: int = 4000, out_dir: Path | None = None) -> Path:
    """Write synthetic parquet + zones CSV to the fixture directory."""
    out_dir = out_dir or config.FIXTURE_DIR
    out_dir.mkdir(parents=True, exist_ok=True)

    sizes = {
        config.TRAIN_MONTH: rows_jan,
        config.TEST_MONTH: rows_feb,
        config.STREAM_MONTH: rows_mar,
    }
    seed = config.RANDOM_SEED
    for month_key, n in sizes.items():
        df = generate_month(month_key, n, seed + int(month_key.split("-")[1]))
        # Coerce datetime columns to microsecond precision. Pandas defaults to
        # nanosecond timestamps which Spark 3.5 cannot read from Parquet
        # ("Illegal Parquet type: INT64 (TIMESTAMP(NANOS,false))"). The official
        # TLC parquet and Spark-written parquet use micros, so this keeps the
        # fixture byte-compatible with the real schema Spark expects.
        for ts_col in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
            df[ts_col] = df[ts_col].astype("datetime64[us]")
        path = config.month_parquet_path(month_key)
        # month_parquet_path already points at the fixture dir when use_fixture()
        # but writing here is safe regardless of the env flag.
        target = out_dir / config.DATASETS[month_key]["filename"].replace(".parquet", "_fixture.parquet")
        df.to_parquet(target, index=False)
        print(f"[fixture] wrote {len(df):,} rows -> {target}")

    zones = generate_zones()
    zones_path = out_dir / config.ZONES_FILENAME
    zones.to_csv(zones_path, index=False)
    print(f"[fixture] wrote {len(zones):,} zones -> {zones_path}")
    return out_dir


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate the synthetic test fixture.")
    parser.add_argument("--rows-jan", type=int, default=12000)
    parser.add_argument("--rows-feb", type=int, default=6000)
    parser.add_argument("--rows-mar", type=int, default=4000)
    args = parser.parse_args()
    write_fixture(args.rows_jan, args.rows_feb, args.rows_mar)
    print("\n[fixture] SYNTHETIC data only — not official NYC TLC data.")


if __name__ == "__main__":
    main()
