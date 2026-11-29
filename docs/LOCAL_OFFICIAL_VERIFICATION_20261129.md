# Local official-data verification — 29 November 2026

## Scope and provenance

Tested runtime commit: `679e698be14d7d81b708dfd64c2ab907d0f8eb98`.
Owner-provided terminal logs and dashboard screenshots were reviewed; the
reviewer did not independently execute the owner's Windows/WSL machine.
Windows + WSL2 Ubuntu, Python 3.11.18, Java 17, PySpark 3.5.4,
Airflow 2.10.5, nbconvert 7.16.6 and Mistune 3.4.0.
Official NYC TLC DEMO data; fixture disabled. FULL-mode end-to-end and
hosted CI are unverified. Local raw files contain 9,554,778 trip rows;
300,000 sampled for DEMO (100,000/month). Taxi zone lookup: 265 rows.
Business-cleaned counts: Jan 90,632; Feb 89,251; Mar 83,428
(total 263,311). Nine business analyses.

## Test and notebook evidence

- `9f26477e688379795ed83d8500dbcc685b662f66`: 95 unit/regression,
  1 end-to-end, 1 streaming behavioral, 4 validation-exit, 7 Airflow tests:
  108 passed. Isolated fixture worktree.
- `679e698be14d7d81b708dfd64c2ab907d0f8eb98`: five notebook tests passed (four repeated and one new
  HTML regression). 109 distinct cases across the two runs, not a single
  full-suite result at the later SHA. pip check clean.
- Official notebook executed at `9f26477`: 59 cells, 26 code cells executed,
  zero errors, 18/18 validation. HTML export passed after dependency update
  (555,980 bytes); one nonblocking missing image alt-text warning.
- The original official CLI run also passed 18/18 at `c597264` with explicit
  Python worker environment settings.

## Actual scheduler-managed runs (UTC)

| Run | Start | End | State | Tasks |
|---|---|---|---|---|
| scheduled__2026-11-28T00:00:00+00:00 | 2026-11-29 15:21:57 | 15:39:02 | success | 5/5 |
| manual__2026-11-29T15:55:51.409244+00:00 | 2026-11-29 15:55:52 | 16:03:13 | success | 5/5 |

Scheduled elapsed 17m05s includes recovery from missing `airflow` on PATH.
The first download task completed on try 2. Manual elapsed 7m21s.
Both runs used the actual scheduler service, not `dags test`. All five task
states were confirmed from Airflow metadata. Final health showed healthy
scheduler and metadata DB.

| Evidence | Scheduled | Manual |
|---|---|---|
| Validation | 18/18 PASS | 18/18 PASS |
| Execution ID | 65829cf81eae | c392f6633729 |
| Model fingerprint | 93d1e05841707b40 | 3e9556607ff6b673 |
| Predictions | 1600 | 1600 |
| Nonempty micro-batches | 8 | 8 |
| Duplicate event IDs | 0 | 0 |
| Prediction mismatches | 0 | 0 |
| Aggregate rows / mismatches | 1041 / 0 | 1041 / 0 |
| Drain verified | true | true |

Model fingerprints match each run's saved artifact, not necessarily across
retrains. Test RMSE reproduced at 9.557190812335886 minutes in both runs
(vs mean baseline 12.242249007209493); test R² 0.3891790866115895.
Scheduled test MAE 6.344264073536878 minutes. January validation RMSE:
LR 9.374541985184909, RF 9.893320663390805, baseline 11.933144281037269.
Train/validation/test counts: 40,327 / 46,487 / 85,679.
Historical March replay, not a live taxi feed; actual destination is a
proxy for planned destination. Metrics are DEMO results, not official TLC
population statistics.

## Spark History UI

| Application | Scheduled ID | Manual ID |
|---|---|---|
| Batch | local-1795966507969 | local-1795967962971 |
| ML | local-1795966605030 | local-1795968056984 |
| Streaming | local-1795966657916 | local-1795968108889 |

All six applications completed. Scheduled UI screenshots showed 264 batch
jobs, 264 completed stages (261 skipped), 89 SQL/DataFrame executions,
93 ML jobs, 144 completed ML tasks and 0 failed ML tasks (local 2 cores).
Streaming queries taxi_predictions and taxi_aggregates both FINISHED without
displayed errors; observed average input/process rates 119.02/202.88 and
71.50/96.08 events/s respectively. Not a throughput benchmark.
History UI opened in Windows after enabling Java IPv4 stack.

## Operational findings and remaining gates

- Missing Airflow CLI on PATH caused scheduler subprocess FileNotFoundError;
  resolved locally by prepending .venv-airflow/bin.
- SQLite lock contention observed with four web workers; one worker used
  for the successful local demo. SQLite remains a development limitation.
- Spark History localhost connection failed with IPv4-mapped IPv6 socket;
  Java IPv4 mode restored browser access.
- These local settings are now documented; the portable launcher in this
  documentation commit still needs a local smoke check.
- Evidence snapshots were saved under the owner's
  `~/nyc-taxi-verification/` (official CLI, notebook, scheduled, manual).
  This file is a reviewed evidence summary, not a copy of the raw log files.
- Owner acceptance, dataset uniqueness across teams and individual member
  preparation remain owner responsibilities. No merge is authorized by this report.
