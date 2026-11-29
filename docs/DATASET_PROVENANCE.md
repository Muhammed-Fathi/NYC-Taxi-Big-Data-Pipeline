# Dataset Provenance

## Official source

NYC Taxi & Limousine Commission — **Yellow Taxi Trip Records** (Parquet).

| Item | URL |
|------|-----|
| Data listing page | https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page |
| Data dictionary (PDF) | https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf |
| File host | `https://d37ci6vzurychx.cloudfront.net/trip-data/` |
| Taxi Zone lookup | `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv` |

## Datasets selected

| Month | File | Role in the pipeline |
|-------|------|----------------------|
| January 2024 | `yellow_tripdata_2024-01.parquet` | Batch analysis + ML training/validation (chronological split) |
| February 2024 | `yellow_tripdata_2024-02.parquet` | ML final test set (untouched until model selection) |
| March 2024 | `yellow_tripdata_2024-03.parquet` | Real-time historical event replay (streaming) |
| Zones | `taxi_zone_lookup.csv` | Pickup/drop-off location names |

**Usage terms:** NYC TLC trip record data is provided for public use under the
TLC's terms; attribution to the NYC Taxi & Limousine Commission is given here and
in the README. See the official listing page for current terms.

## Provenance recorded by `src/download_data.py`

When run on a machine with internet, `python -m src.download_data --mode DEMO`
(or `FULL`) records the following to `outputs/reports/dataset_provenance.json`
for each file:

* exact file size in bytes,
* SHA-256 checksum,
* row count (from Parquet metadata — no full scan),
* the Parquet column schema,
* the DEMO subset row count (DEMO mode only),
* the source URL and download timestamp.

This script **never silently substitutes** other data: if a file cannot be
downloaded or fails validation, the provenance entry is marked `blocked` with the
exact error and the script exits non-zero.

## ⚠️ Sandbox network blocker (disclosed honestly)

The official NYC TLC host `d37ci6vzurychx.cloudfront.net` is **not reachable
from the development sandbox** used to build this project. The hostname
**resolves** correctly via DNS (`d37ci6vzurychx.cloudfront.net` →
`52.84.168.186`, an AWS CloudFront IP — verified), but the sandbox's
network-egress filter **resets the TLS handshake** to any host outside its
allow-list (`curl: (35) OpenSSL SSL_connect: SSL_ERROR_SYSCALL … ;
TLS/SSL connection has been closed (EOF) (_ssl.c:992)`). Only `pypi.org`,
`files.pythonhosted.org`, and `github.com`/`api.github.com`/`codeload.github.com`
permit outbound TLS. This is a network-egress restriction of the sandbox,
**not** a problem with the official source.

> **Hostname correction (verified):** An earlier version of this repo used the
> typo `d37ci6vzurychq.cloudfront.net` (note the `q`). The correct host —
> confirmed by fetching the authoritative NYC TLC page
> `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page` directly — is
> `d37ci6vzurychx.cloudfront.net` (note the `x`). Every download link on that
> page uses the `chx` host. The typo has been corrected in all source files,
> docs, the notebook generator, and the generated notebook.

Consequences:

* The official dataset could **not** be downloaded inside the sandbox, so no
  official-data checksums, file sizes, or row counts are recorded here.
* `python -m src.download_data --mode DEMO` exits non-zero (code 1) and records
  a `blocked` provenance entry per file with the exact TLS error — it never
  silently substitutes other data.
* To obtain the real official data and the real provenance JSON, run
  `python -m src.download_data --mode DEMO` (or `FULL`) on any machine with
  internet access. The rest of the pipeline is identical.

## Synthetic test fixture (clearly disclosed)

Because the official host is unreachable in the sandbox, a **synthetic test
fixture** (`src/fixture_data.py`) is used to verify that the pipeline code is
correct and executable end-to-end. The fixture:

* mimics the **exact official Parquet schema** (same column names and types),
* injects ~5% invalid rows (bad timestamps, negative distances, out-of-range
  locations, duplicates) so the cleaning logic is genuinely exercised,
* gives the trip duration a **learnable signal** from pre-trip features (route,
  rush hour, weekend, passenger count) + noise, so the ML models sensibly beat
  the naive baseline,

but it is **NOT official NYC Taxi data** and its statistics are **NOT** official
statistics. Every report and notebook output produced from the fixture is labeled
`SYNTHETIC TEST FIXTURE (not official NYC TLC data)`.

### DEMO sample membership & reproducibility scope

DEMO mode applies a **deterministic, reproducible subset** of the source data:

* **Fixture source:** the synthetic fixture rows are generated once from
  `config.RANDOM_SEED = 42`. Re-generating the fixture with the same seed
  produces an **identical row set** (same rows, same order, same injected
  invalid rows). This is the basis of all sandbox-verified numbers.
* **Official source (DEMO):** `src/download_data.py` uses
  `orderBy(F.rand(seed)).limit(n_rows)` with `DEMO_SAMPLE_ROWS=100000`.
  Repeatability was observed on the tested local environment; cross-platform
  sample identity is not guaranteed for arbitrary partition layouts.
* **Reproducibility scope:** DEMO numbers (row counts, ML metrics, streaming
  counts, validation checks) are reproducible only when (a) the same mode
  (DEMO/FULL) and (b) the same seed are used. FULL mode uses the entire official
  dataset (no sampling), so its statistics match the official source exactly.
* **Not a claim about official statistics:** DEMO metrics are *not* official NYC
  TLC statistics. They demonstrate that the pipeline runs correctly on a
  representative subset. Official statistics require FULL mode on real data.

### Fixture row counts (real, sandbox-verified)

| Month | Rows (incl. injected duplicates) |
|-------|----------------------------------|
| January 2024 | 8,010 (configurable) |
| February 2024 | 4,010 |
| March 2024 | 2,410 |

These are generated deterministically from `config.RANDOM_SEED = 42`.

## Verified local download instructions (official data)

The four official URLs below were verified against the authoritative NYC TLC
page (`https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`, fetched
directly). Run on any machine with internet access:

```bash
# 1. Download + validate the real official datasets (records provenance)
python -m src.download_data --mode DEMO     # or FULL for complete datasets

# 2. Run the rest of the pipeline — identical code, real data
python -m src.batch_processing
python -m src.machine_learning
python -m src.streaming --max-batches 3
python -m src.validate_outputs             # exit 0 = PASS
```

The exact official file URLs used by the pipeline (from `src/config.py`):

| File | URL |
|------|-----|
| January 2024 | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet` |
| February 2024 | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-02.parquet` |
| March 2024 | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-03.parquet` |
| Taxi Zone Lookup | `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv` |

After step 1, `outputs/reports/dataset_provenance.json` contains the real
checksums, sizes, and row counts for the official files. The development sandbox blocked outbound TLS; the official download and
schema validation subsequently succeeded locally in WSL2.

## Reproducing with real official data

```bash
# 1. Download + validate the real official datasets (needs internet)
python -m src.download_data --mode DEMO     # or FULL

# 2. Run the rest of the pipeline — identical code, real data
python -m src.batch_processing
python -m src.machine_learning
python -m src.streaming --max-batches 8
python -m src.validate_outputs
```

After step 1, `outputs/reports/dataset_provenance.json` contains the real
checksums, sizes, and row counts for the official files.

## Local official provenance (2026-11-29)

| File | Raw rows | DEMO rows |
|---|---:|---:|
| January 2024 | 2,964,624 | 100,000 |
| February 2024 | 3,007,526 | 100,000 |
| March 2024 | 3,582,628 | 100,000 |
| Total trips | 9,554,778 | 300,000 |

Taxi zone lookup: 265 rows. All four inputs passed local validation. The
original source files and generated provenance JSON remain local/gitignored.
See [local verification evidence](LOCAL_OFFICIAL_VERIFICATION_20261129.md).
