# Project Plan

**Project:** NYC Taxi Intelligence — End-to-End Big Data Pipeline
**Team:** 3 students · **Marks:** 15 · **Deadline:** 19 December 2026, 11:59 PM
**Repo:** https://github.com/Muhammed-Fathi/NYC-Taxi-Big-Data-Pipeline
**Base commit (main):** `17377664300487f7f2a1a693f575822d133ec05b`
**Working branch:** `arena/f33c92e1-nyc-taxi-big-data-pipeline`

## Roles (working agreement)

* **Repository Owner** — final decisions, authorizes merging.
* **Independent Engineering Reviewer (ChatGPT)** — reviews correctness, tests,
  acceptance evidence.
* **Implementation Engineer (Arena)** — develops, tests, documents, delivers.
  Does **not** merge, approve PRs, modify main, or declare final acceptance.

All acceptance status remains `PENDING_INDEPENDENT_REVIEW`.

## Phases

1. **Discovery & planning** — inspect repo, read PDF, requirements matrix,
   architecture. ✅
2. **Dataset & environment** — official source verified; download script written;
   Java 17 + PySpark 3.5.4 + Airflow 2.10.5 installed and verified. Official host
   blocked in sandbox → synthetic fixture for code verification. 🔶
3. **Batch processing** — cleaning, features, 9 Spark SQL analyses, persisted
   cleaned data. ✅ (verified on fixture)
4. **Machine learning** — chronological split, baseline, LR, RF, evaluation,
   selection, save/reload. ✅ (verified on fixture)
5. **Streaming** — producer, readStream/writeStream, model inference, watermark,
   checkpoint recovery, bounded termination. ✅ (verified on fixture)
6. **Airflow** — DAG with correct deps, retries, timeouts, failure propagation;
   all tasks executed via `airflow tasks test`. ✅
7. **Notebook & docs** — 30-section notebook (Run All verified), README, Spark UI
   guide, Airflow guide, discussion guide, requirements matrix. ✅
8. **Final verification** — 41 tests pass, integration PASS 10/10, notebook Run
   All clean. 🟦 pending independent review.

## Architecture

Official NYC TLC data → download & validate → Spark SQL batch cleaning →
feature engineering → Spark ML training/evaluation → saved PipelineModel →
March event producer → Structured Streaming → real-time inference +
aggregations → persisted outputs → final validation & reporting. Airflow
orchestrates all stages.

## Dataset

* January 2024 — batch + ML train/validation.
* February 2024 — ML final test.
* March 2024 — streaming replay.
* Taxi Zone lookup — location names.

Modes: DEMO (subset) and FULL (complete). Synthetic fixture used only when the
official host is unreachable (clearly disclosed).

## Deliverables

* `notebooks/NYC_Taxi_Big_Data.ipynb` — main academic deliverable.
* `src/` — shared implementation.
* `dags/nyc_taxi_pipeline.py` — Airflow DAG.
* `tests/` — 41 automated tests.
* `docs/` — plan, requirements checklist, dataset provenance, Spark UI guide,
  Airflow guide, discussion guide, verification report.
* `README.md` — runnable from a fresh clone.

## Known blockers / limitations

* Official NYC TLC host unreachable in the sandbox → fixture used for code
  verification; real data requires a local `python -m src.download_data` run.
* Airflow scheduler-managed run not started inside the sandbox (tasks executed
  individually via `airflow tasks test`); a full scheduler run is documented for
  local execution.
