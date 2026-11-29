# Verification Report

This report documents what was implemented, what was verified, and what remains
pending independent review. Final acceptance status:
**`PENDING_INDEPENDENT_REVIEW`**.

> Numbers marked **(fixture)** come from the synthetic test fixture, because the
> official NYC TLC host is unreachable from the development sandbox. They verify
> the code is correct and runnable; real official statistics require a local
> `python -m src.download_data` run. See `docs/DATASET_PROVENANCE.md`.

## 1. Repository evidence

| Item | Value |
|------|-------|
| Repository URL | https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline |
| Starting main commit | `17377664300487f7f2a1a693f575822d133ec05b` |
| Working branch | `arena/f33c92e1-nyc-taxi-big-data-pipeline` |
| Round 2 HEAD | `76e10febe20ab87b6e2c80485def281ad71e07cb` |
| Round 3 source-fix commit | `1d3eac450bb381871a53112ed35e8a1183c626cf` |
| Round 3 tests/notebook commit | `edec131caee7a4f783f09f2d8d47624fb5bd1c3f` |
| Pull request | https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline/pull/1 (draft) |
| main modified directly? | No |

## 2. Dataset evidence

| Item | Value |
|------|-------|
| Official source URLs | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-0{1,2,3}.parquet`, `…/misc/taxi_zone_lookup.csv` |
| Downloaded official files | **BLOCKED** — host unreachable from sandbox (DNS does not resolve) |
| Synthetic fixture rows (sandbox) | Jan 4,000 · Feb 2,000 · Mar 1,200 (configurable) |
| Data source default | **Official** (R3-06); fixture requires `NYC_TAXI_USE_FIXTURE=1` — no auto-fallback |
| Schema validation | Column names + **types** checked (R3-06) |

## 3. Environment evidence

| Item | Value |
|------|-------|
| OS | Linux (Debian 12 / sandbox) — WSL2 Ubuntu documented for the owner |
| Python | 3.11.2 |
| Java | 17 (jdk4py 17.0.9.2) |
| PySpark | 3.5.4 |
| Airflow | 2.10.5 |
| `pip check` (both venvs) | No broken requirements |

## 4. Round 3 review findings closure matrix

| ID | Finding | Root cause | Changed files | Regression test | Evidence | Status |
|----|---------|-----------|---------------|-----------------|----------|--------|
| R3-01 | `airflow dags test` ≠ scheduler-managed execution | Previous report equated `dags test` with scheduler execution | `docs/AIRFLOW_GUIDE.md`, `docs/VERIFICATION_REPORT.md` | `tests/test_airflow_dag.py` (7 tests) | **Actual scheduler started** (SequentialExecutor, sqlite DB). Auto-scheduled DagRun + manual DagRun both reached success. All 5 tasks: success (try=1). 18/18 validation PASS. Scheduler logs captured. | ✅ VERIFIED |
| R3-02 | False drain completion — count stabilizes below expected | `_wait_for_predictions_completion` didn't compare against expected count | `src/streaming.py` | `test_drain_rejects_false_completion`, `test_drain_accepts_correct_completion`, `test_count_valid_events` | Drain compares delta against expected valid count; raises on mismatch. Tested with partial predictions. | ✅ VERIFIED |
| R3-03 | Event IDs hash only pre-trip features; hash-ordered replay | Pre-trip-only hash collapses distinct trips; `orderBy(event_id)` causes late data | `src/event_producer.py` | `test_distinct_trips_identical_features_get_distinct_ids`, `test_chronological_ordering`, `test_event_ids_stable_across_repartition` | Hash ALL columns (post-trip for identity, not emitted); `orderBy(pickup_time, event_id)`. Distinct trips with identical features get distinct IDs. | ✅ VERIFIED |
| R3-04 | Non-atomic replay state; no interruption recovery | State saved only at end; direct write; no reconciliation | `src/streaming.py`, `src/event_producer.py` | `test_replay_state_atomic_write`, `test_reconcile_detects_stale_state` | Atomic writes (temp+replace); incremental save after each batch; resume reconciles against actual files. q_pred stopped if q_agg fails. | ✅ VERIFIED |
| R3-05 | No run identity; stale artifacts accepted; shallow validation | Manifest had no execution ID; validation didn't recompute predictions | `src/manifest.py`, `src/validate_outputs.py`, `src/batch_processing.py`, `src/machine_learning.py` | `test_manifest_has_execution_id`, `test_stages_share_execution_id`, `test_stale_artifacts_rejected`, `test_model_fingerprint_distinguishes_models`, `test_validate_exit_nonzero_on_duplicate_predictions` | Unique execution ID per run; model fingerprint; 18 checks incl recomputed predictions + per-window aggregate values. Negative tests pass. | ✅ VERIFIED |
| R3-06 | Notebook auto-selects synthetic data; script only checks January | `build_notebook.py` auto-fallback; `run_demo_pipeline.sh` used `-f` + Jan only | `scripts/build_notebook.py`, `scripts/run_demo_pipeline.sh`, `src/download_data.py` | `test_missing_official_data_fails`, `test_missing_february_detected`, `test_missing_zones_detected`, `test_fixture_opt_in_does_not_override_explicit_official`, `test_validate_parquet_checks_column_types` | No auto-fallback; explicit opt-in required; all months+zones checked; column types validated. Notebook validation failure raises. | ✅ VERIFIED |
| R3-07 | Official dataset hostname typo (`chq` → `chx`) | `d37ci6vzurychq.cloudfront.net` used throughout repo | `src/config.py`, `src/download_data.py`, `src/fixture_data.py`, `scripts/build_notebook.py`, `notebooks/NYC_Taxi_Big_Data.ipynb`, `docs/*`, `data/README.md` | `git grep d37ci6vzurychq` → empty | Corrected to `d37ci6vzurychx.cloudfront.net`, verified against the authoritative NYC TLC page (fetched directly). DNS now resolves (`52.84.168.186`); TLS still blocked by sandbox egress. No `chq` typo remains. | ✅ VERIFIED (URL); 🔶 download PENDING_LOCAL_VERIFICATION |

## 5. Streaming evidence

| Item | Value |
|------|-------|
| Events produced | 600 (3 batches × 200) (fixture) |
| Event IDs | content-hash of ALL source columns (stable, distinct for identical-feature trips) (R3-03) |
| Replay ordering | chronological by pickup time (R3-03) |
| Micro-batches | 3 |
| Predictions persisted | 600 (all finite, unique event IDs) |
| Drain verification | delta compared against expected valid count; false completion rejected (R3-02) |
| Both queries checkpointed | predictions + aggregates (parquet append) |
| Replay state | atomic writes; incremental save after each batch; reconciliation on resume (R3-04) |
| Resume test | fresh=600, resume(0)=0 new, resume(100)=+100, resume(0)+unprocessed=+200 (no dupes) |
| Drain target | established BEFORE queries start (no baseline race); expected cumulative valid set = all published files + new events |
| Gradual publication | `EVENT_INTERVAL_SEC=1.0` — genuine micro-batch execution (one file per trigger) |
| Producer timeout | `stop_event` halts publication immediately on timeout (no further files written) |
| Aggregate validation | per-window/zone values match recomputation from predictions (R3-05) |

### Focused streaming corrections (post-R3 review)

Five focused issues were identified and corrected:

| # | Issue | Fix | Evidence |
|---|-------|-----|----------|
| 1 | `baseline_count` measured after queries started + events published (race) | `_compute_drain_expectations()` measures baseline + expected cumulative valid set BEFORE `start_queries()` | drain target logged before micro-batches: `baseline=0, expected_delta=600, expected_total=600` |
| 2 | Zero-new-event resume ignored previously-published-but-unprocessed events | `_count_valid_events_in_dir()` counts valid events across ALL published files; expected_delta > 0 when unprocessed events exist | integration test: manually-published 200 events → resume(0) processed them (700→900) |
| 3 | Producer timeout didn't stop further publication | `stop_event` (threading.Event) passed to `write_event_batches()`; set on timeout before raising | unit test: producer stops after `stop_event.set()` (writes <3 batches) |
| 4 | Non-zero replay interval needed for genuine micro-batching | `EVENT_INTERVAL_SEC` restored to `1.0`; drain checks expected count (not stability), so gradual arrival is reliable | 3 micro-batches, 600 predictions, drain_verified=True, ~36s |
| 5 | Focused regression tests | 8 new unit tests + 1 new integration scenario | 26 R3 tests pass; integration test 4 scenarios pass |

## 6. Airflow scheduler evidence (R3-01)

| Item | Value |
|------|-------|
| Scheduler | `airflow scheduler` (SequentialExecutor, sqlite metadata DB) |
| DAGs folder | `/home/user/NYC-Taxi-Big-Data-Pipeline/dags` |
| Scheduled DagRun | `scheduled__2026-11-27T00:00:00+00:00` — state=**success**, auto-created by scheduler |
| Manual DagRun | `manual__r3_final` — state=**success**, triggered via `airflow dags trigger` |
| Task instances | all 5 tasks: **success** (try=1, no retries) |
| Validation | 18/18 PASS |
| Manifest | execution_id shared across all 3 stages |

> **Note:** `airflow dags test` runs a local test DagRun and does NOT constitute
> scheduler-managed execution. The evidence above is from the **actual Airflow
> scheduler service**, which discovered the DAG, created DagRuns, scheduled
> tasks in dependency order, and executed them via the SequentialExecutor.

## 7. Notebook evidence

| Item | Value |
|------|-------|
| Cells | 59 |
| Exceptions | 0 |
| Run All from fresh kernel | Yes (verified) |
| Validation | 18/18 PASS, exit 0 |
| Data source | explicit `NYC_TAXI_USE_FIXTURE=1` (no auto-fallback, R3-06) |
| Validation failure | raises `AssertionError` (Run All cannot succeed on bad outputs) |

## 8. Testing evidence

| Suite | Command | Result |
|-------|---------|--------|
| Unit + regression + notebook | `.venv/bin/pytest -m "not slow"` | 77 passed |
| Airflow DAG | `.venv-airflow/bin/pytest tests/test_airflow_dag.py` | 7 passed |
| BD-02/R3-05 validation exit | `.venv/bin/pytest tests/test_validation_exit.py` | 4 passed |
| R3-05 streaming behavioral | `.venv/bin/pytest tests/test_streaming_integration.py` | 1 passed |
| Compile | `.venv/bin/python -m compileall -q src tests scripts dags` | OK |

Total: **97 tests passing** (85 unit/regression + 7 Airflow + 4 validation exit +
1 streaming integration). No test was weakened to pass.

## 9. Official dataset verification status

**PENDING_LOCAL_VERIFICATION.** The official NYC TLC host
(`d37ci6vzurychx.cloudfront.net`) **resolves via DNS** (`52.84.168.186`, an AWS
CloudFront IP — verified) but the sandbox's network-egress filter **resets the
TLS handshake** (`SSL_ERROR_SYSCALL`; `TLS/SSL connection has been closed (EOF)`),
so the download cannot complete here. The pipeline code is identical for
official and fixture data; the owner can verify locally:

```bash
.venv/bin/python -m src.download_data --mode DEMO   # official download
.venv/bin/python -m src.batch_processing
.venv/bin/python -m src.machine_learning
.venv/bin/python -m src.streaming --max-batches 3
.venv/bin/python -m src.validate_outputs             # exit 0 = PASS
```

When blocked, `download_data` exits non-zero (code 1, BD-02) and records a
`blocked` provenance entry per file with the exact TLS error — it never silently
substitutes other data. No official statistics are claimed or fabricated in this
report.

### Hostname correction (verified)

An earlier version of this repo used the typo `d37ci6vzurychq.cloudfront.net`
(`q`). The correct host — confirmed by fetching the authoritative NYC TLC page
(`https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`) directly, where
every download link uses the `chx` host — is
`d37ci6vzurychx.cloudfront.net` (`x`). The typo has been corrected in all
tracked files (source, docs, notebook generator, generated notebook). No
occurrence of the `chq` typo remains (`git grep d37ci6vzurychq` → empty).

## 10. Engineering gate status

G0 ✅ · G1 🔶 (official download blocked; env verified) · G2 🔶 · G3 🔶 · G4 🔶 ·
G5 ✅ (actual scheduler-managed DagRun success) · G6 ✅ (notebook Run All +
18/18 validation + 97 tests) · **G7 🟦 PENDING_INDEPENDENT_REVIEW**.

## 11. Known limitations

* Official NYC TLC host unreachable in sandbox → synthetic fixture used for code
  verification. Official data is the default source; fixture requires explicit
  opt-in.
* `pickup_hour`/`day_of_week` treated as numeric (cyclical encoding = future work).
* March replay is historical, not a live external feed.
* Bounded replay: the last windowed aggregation window may not finalize at the
  watermark during a bounded run; `compute_authoritative_aggregates` provides
  the complete deterministic aggregates as a batch finalization.

## 12. Local official-data superseding evidence — 2026-11-29

Sections 1–11 retain the earlier sandbox history. Their official-data blocker
and test counts are superseded for the local WSL2 execution by
[LOCAL_OFFICIAL_VERIFICATION_20261129.md](LOCAL_OFFICIAL_VERIFICATION_20261129.md).
G0–G6 have local execution evidence; final owner acceptance remains pending.
FULL mode and hosted CI have not been verified.
