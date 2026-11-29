# Academic Discussion Guide

Simple-English explanations and likely discussion questions so all three team
members can understand and explain the **whole** project.

> Participation note: this guide does not attribute specific work to specific
> team members. All three members participated in every component, and every
> member should be able to explain the entire pipeline.

## 1. What the project does

It builds one connected Big Data pipeline for NYC Yellow Taxi data:

1. **Clean and analyze** historical trips with Spark SQL.
2. **Predict trip duration** with Spark ML before a trip begins.
3. **Replay March trips as a stream** and predict on them in real time with
   Spark Structured Streaming.
4. **Orchestrate** all of it with Apache Airflow.

## 2. Why this dataset?

NYC Taxi data is real, public, large, and rich (timestamps, locations, fares,
distances). It lets us answer real business questions and train a useful
regression model. Each team must use a different dataset; this one is ours.

## 3. What "Big Data" means here

The official files have millions of rows per month — too large for a laptop to
process comfortably with plain Python/Pandas. Spark distributes the work across
cores/partitions and only collects small aggregated results to the driver.

## 4. Why Spark?

Spark gives one engine for SQL, streaming, and ML, with a UI for monitoring. It
handles partitioning, shuffles, and fault tolerance for us.

## 5. How Spark SQL works here

We register the cleaned trips as a **temporary view** and run real SQL
(`GROUP BY`, `JOIN` with zones, window functions like `SUM(COUNT(*)) OVER ()`).
Spark computes aggregations across partitions; only the small result is collected
to Pandas for plotting. We never replace Spark SQL with Pandas.

## 6. How data cleaning works

Sequential rules on survivors: duplicates, bad timestamps, implausible durations,
bad distances, out-of-range locations, extreme fares, invalid totals, invalid
passenger counts. Counts are computed **sequentially** so they sum exactly to the
total removed (consistent accounting). Negative fares are kept for business
analysis (refunds) but excluded from ML (a fare is unknown before a trip).

## 7. The business analyses

Demand by hour, busiest pickup locations, longest-duration routes, demand by day
of week, revenue by hour, distance vs fare, payment distribution, weekend vs
weekday, passenger distribution. Each answers a business question with a SQL
query, a result, and an interpretation.

## 8. How Structured Streaming works

A `readStream` reads JSON event files as they arrive; `writeStream` writes
predictions/aggregates. Spark processes data in **micro-batches**. We use
`maxFilesPerTrigger=1` to get one micro-batch per file and a **watermark** +
**tumbling window** for time-based aggregation.

## 9. What a micro-batch is

A small batch of data processed together at a trigger (every 2 seconds here).
Each file of events becomes one micro-batch, so we see several micro-batches per
run.

## 10. What checkpointing is

A checkpoint records how much of the stream has been processed. On restart, Spark
continues from the checkpoint instead of re-reading old files, so **no duplicate
outputs**. Both streaming queries (predictions + aggregates) are checkpointed to
parquet sinks (the aggregate query was previously a memory sink with no persistent
checkpoint — fixed in BD-05). We verified: resume with 0 new events → 0 new
predictions; resume with 200 new events → exactly +200 predictions.

## 11. How historical replay works

The producer reads March records and writes them as JSON event files gradually.
Events arrive **after** the query starts. This is a **replay**, not a live NYC
feed — clearly disclosed.

## 12. Time semantics

* **Event time** = `tpep_pickup_datetime` (when the trip started).
* **Arrival time** = when the producer writes the file.
* **Processing time** = when Spark runs the micro-batch.
The watermark is on event time (30 min) — generous so valid replayed events are
not dropped.

## 13. How the ML models work

* **Baseline:** always predict the training-mean duration.
* **Linear Regression:** a Spark ML Pipeline — `StringIndexer` +
  `OneHotEncoder` on location IDs, `VectorAssembler`, then `LinearRegression`.
* **Random Forest:** same feature pipeline + `RandomForestRegressor` (30 trees,
  depth 6, fixed seed).

## 14. Why regression?

Trip duration is a **number** (minutes), so this is a regression problem, not
classification.

## 15. What the metrics mean

* **MAE** — average absolute error in minutes (easy to interpret).
* **RMSE** — root mean square error; penalizes large errors more.
* **R²** — fraction of variance explained (1 = perfect, ≤0 = worse than the mean).

## 16. What data leakage is

Using information not available at prediction time (e.g., the actual drop-off
time, distance, fare). We prevent it: only pre-trip features are used; the target
comes from historical timestamps but the model never sees post-trip columns.

## 17. Why chronological splitting?

Random splitting would let future data train the past (temporal leakage). We
split January chronologically (early=train, late=validation) and keep February
untouched as the final test, used only **after** model selection.

## 18. How the model is saved and reused

The selected `PipelineModel` is saved to `models/trip_duration_model` and
**reloaded** by the streaming stage — the same artifact, not a copy or a fake.

## 19. How Airflow orchestrates

A DAG defines the five tasks in order. Airflow runs them, retries on failure,
respects dependencies, and prevents overlapping runs. A failed Spark stage fails
its Airflow task, blocking downstream tasks.

## 20. What a DAG is

A **Directed Acyclic Graph** of tasks with dependencies and no cycles. Airflow
runs tasks in topological order.

## 21. How task dependencies work

`download → batch → train → stream → validate`. A task only runs after its
upstream tasks succeed.

## 22. How retries and failures work

Each task has `retries=2` and a timeout. If a task ultimately fails, downstream
tasks do not run (failure propagation).

## 23. How Spark UI works

It shows Jobs, Stages, Tasks, Executors, SQL plans, DAGs, shuffles, and the
Structured Streaming tab (micro-batch progress, input/processing rates). See
`docs/SPARK_UI_GUIDE.md`.

## 24. How the four technologies are integrated

Batch → produces cleaned data → ML trains on it → ML saves a model → Streaming
loads that model and predicts on live events → results are validated. Airflow
runs the whole chain. Shared `src` modules keep the logic identical across the
notebook, Airflow, and tests.

---

## Likely discussion questions

**Q: Is the streaming data live?**
A: No — it is a historical March replay. This is disclosed everywhere.

**Q: Why does the model not perform better?**
A: Pre-trip features (hour, day, locations, passengers) only partially explain
duration; traffic, weather, and actual route are unknown at booking time. On real
data the model still beats the baseline; on the synthetic fixture it does too
(R² ≈ 0.2).

**Q: Why use a fixture at all?**
A: The sandbox cannot reach the NYC TLC host. The fixture lets us verify the code
is correct and runnable. The official dataset is the **default** source; the
fixture requires explicit opt-in (`NYC_TAXI_USE_FIXTURE=1`) — there is no
auto-fallback (BD-03). Run `python -m src.download_data` locally for real data.

**Q: How do you prevent duplicate streaming output?**
A: Both queries are checkpointed to parquet sinks (BD-05). Verified: resume with
no new events → no new predictions; resume with 200 → exactly +200.

**Q: How do you know the model used in streaming is the real one?**
A: The streaming stage calls `PipelineModel.load` on the path saved by the ML
stage; the run manifest records the `model_path` and the validator checks the
model belongs to the current run (BD-08). The validator runs 16 checks and exits
non-zero on any failure (BD-02).

**Q: What is a shuffle and where does it happen?**
A: Data movement between stages, needed for `JOIN` and `GROUP BY`. It shows in
Spark UI as shuffle read/write.
