# V7 Offline Execution Verification

Date: 2026-11-30
Environment: Windows, WSL2 Ubuntu
Python: 3.11.18
Spark: 3.5.4
Airflow: 2.10.5

## Changes

- Added explicit offline cached-data mode.
- Preserved normal online download behavior.
- Added V7 Windows dashboard launcher.
- Improved scheduler heartbeat handling during active tasks.
- Preserved existing Airflow metadata and Spark event logs.

## Verified results

- VS Code: opened successfully offline.
- Airflow Dashboard: opened successfully offline.
- Spark History Server: opened successfully offline.
- Official raw dataset: 9,554,778 rows.
- Raw dataset checksums: all four files matched.
- Data acquisition: local_cache.
- DEMO input: 300,000 records.
- Cleaned records: 263,311.
- Business analyses: 9.
- Selected model: Linear Regression.
- Test RMSE: 9.557190812335886 minutes.
- Baseline RMSE: 12.242249007209493 minutes.
- Test R2: 0.3891790866115895.
- Streaming predictions: 1,600.
- Nonempty micro-batches: 8.
- Duplicate event IDs: 0.
- Prediction mismatches: 0.
- Aggregate rows: 1,041.
- Aggregate mismatches: 0.
- Stream drain: verified.
- Airflow tasks: 5/5 successful.
- Final validation: 18/18 PASS.
- Dataset regression tests: 11 passed.
- Scheduler heartbeat after execution: healthy.

## Execution evidence

Run ID: manual__2026-11-30T07:33:22.747949+00:00
Start UTC: 2026-11-30 07:33:23
End UTC: 2026-11-30 07:38:10
Duration: approximately 4 minutes 47 seconds
Execution ID: 72f81a44b170
Model fingerprint: aa9c6c862886aab3

## Scope and limitations

Evidence is based on owner-provided local logs and screenshots.
V7 is configured for the owner's existing local environment.
Offline execution requires previously downloaded official data
and installed dependencies.
DEMO mode was verified end-to-end.
FULL-mode execution and hosted CI remain unverified.
Raw cache checksums were verified before the offline run.
The streaming source is historical event replay.
A busy scheduler warning is not equivalent to healthy status.

## Usage

Use scripts/Start_NYC_Taxi_Dashboards_V7.bat
instead of V6 on the configured Windows/WSL machine.

Avoid running the notebook and Airflow pipeline simultaneously.
