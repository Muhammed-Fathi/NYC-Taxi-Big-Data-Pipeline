# Spark UI Monitoring Guide

Spark UI is **explicitly required** by the project. This guide explains how every
team member can open Spark UI and explain what it shows about this project's jobs.

## 1. How to access Spark UI

While a Spark application is running, the Spark UI is served from the **driver**.

* **Typical address:** `http://localhost:4040`
* Spark picks the next available port (4041, 4042, …) if 4040 is busy.
* In this project, `src/config.py` enables the UI (`spark.ui.enabled=true`,
  `spark.ui.port=4040`) for the notebook and pipeline stages.

### Find the actual URL at runtime

* **In the notebook:** the first SparkSession cell prints
  `spark.sparkContext.uiWebUrl`.
* **From a running app:** look at the startup log line
  `INFO SparkUI: Bound SparkUI to 0.0.0.0, and started at http://...:4040`.
* **After completion:** Spark event logs are written to
  `outputs/spark-events/` (`spark.eventLog.enabled=true`). From the repo root:
  ```bash
  bash scripts/start_dashboard.sh history
  ```
  Open http://127.0.0.1:18080. The launcher uses the installed PySpark jars,
  the project event-log directory, loopback binding and Java IPv4 mode
  (verified fix for Windows/WSL localhost access).

## 2. What to look at

### Jobs
A **Job** is created for each Spark **action** (e.g., `count()`, `show()`,
`write.parquet()`). The Jobs page lists each job, its status, and the stages it
contains. In this project, examples of actions that create jobs: `df.count()`
during cleaning accounting, `spark.sql(...).show()`, `model.fit(train)`,
`writeStream` micro-batches.

### Stages
Each job is broken into **Stages** (separated by shuffles). The Stages page shows
the DAG of stages, shuffle read/write, and the number of tasks per stage.

### Tasks
A **Task** is the smallest unit of work, run on an executor. The stage detail page
shows per-task duration, locality, GC time, and shuffle metrics. Watch for
**skew** (one task much slower than the others).

### Executors
The Executors page shows allocated executors, memory used, cores, and tasks
completed. In local mode you see one executor (the driver) with the configured
cores (`local[2]` in DEMO, `local[*]` in FULL).

### SQL / DataFrame tab
For Spark SQL queries (our 9 business analyses), the SQL tab shows the
**executed plan**, physical operators, and per-node metrics. This is where you see
joins (`trips LEFT JOIN zones`), aggregations (`GROUP BY`), and window functions
(`SUM(COUNT(*)) OVER ()`).

### Directed Acyclic Graph (DAG)
Each job/stage page renders a visual DAG of RDD/operator dependencies, including
**shuffle boundaries** (where data moves between stages).

### Structured Streaming queries
When the streaming query is running, a **Structured Streaming** tab appears,
showing each query, its input rate, processing rate, batch duration, and the
list of micro-batches with `numInputRows` and latency. This is how you monitor
the March replay micro-batches in real time.

## 3. Key metrics to explain in the discussion

* **Input/processing rate** — events per second ingested by the stream.
* **Batch duration** — how long each micro-batch took.
* **Shuffle read/write** — data moved between stages (joins, aggregations).
* **Task skew** — uneven work across tasks.
* **Failed jobs/stages** — show up in red; click to see the exception.

## 4. Enabling event logs (already configured)

`src/config.py` sets:
```python
.config("spark.eventLog.enabled", "true")
.config("spark.eventLog.dir", str(SPARK_EVENTS_DIR))   # outputs/spark-events
```
So even after a stage finishes you can replay it in the History Server.

## 5. Quick local check

```bash
# Terminal 1 — start the notebook (UI on :4040)
.venv/bin/jupyter notebook notebooks/NYC_Taxi_Big_Data.ipynb
# Terminal 2 — open the UI
xdg-open http://localhost:4040      # or just browse there
```

If you run several Spark apps at once, check ports 4041, 4042, … .

## 6. Discussion checklist (all three members)

Each member should be able to:

1. Open Spark UI and state the driver URL.
2. List the current Jobs and which action created each.
3. Open a Stage and explain Tasks vs. Stages.
4. Find the SQL plan for one business analysis query.
5. Locate the Structured Streaming tab and explain micro-batch progress.
6. Explain what a shuffle is and where it happens in this project.

## 7. Local official-data evidence

The official scheduled run displayed 264 completed batch jobs, 264 completed
stages, 89 SQL/DataFrame executions, and 93 ML jobs (144 completed executor
tasks, zero failed). Both streaming queries finished without displayed errors.
See [local evidence](LOCAL_OFFICIAL_VERIFICATION_20261129.md).
