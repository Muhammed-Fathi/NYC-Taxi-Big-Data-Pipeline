"""Final output validation and reporting stage.

Verifies that every stage produced its artifacts and that they are mutually
consistent and belong to the **same execution** (R3-05). Uses the run manifest
(``src.manifest``) to establish artifact identity and provenance, so stale
artifacts from a previous run can never satisfy a new execution's validation.

Exit code (review finding BD-02): ``__main__`` exits 0 only when ALL mandatory
checks pass, and non-zero on any failure.

R3-05 validation depth:
* Execution ID: every stage must belong to the same execution.
* Model fingerprint: the saved model's fingerprint must match the manifest.
* Prediction recomputation: persisted predictions must match predictions
  recomputed from the current saved model (catches model replacement and
  modified prediction values).
* Finite predictions: all predictions must be finite (not NaN/inf).
* Exact reconciliation: accepted events must exactly match prediction count.
* Per-window aggregate values: aggregate rows must match recomputation.
"""
from __future__ import annotations

import json
import math
import sys
from datetime import datetime, timezone
from typing import Any

from src import config


def _check(name: str, ok: bool, detail: str = "") -> dict[str, Any]:
    return {"name": name, "status": "PASS" if ok else "FAIL", "detail": detail}


def _finite(v: Any) -> bool:
    try:
        return v is not None and math.isfinite(float(v))
    except (TypeError, ValueError):
        return False


# Floating-point tolerance for prediction comparison.
PRED_TOLERANCE = 1e-4


def validate_all(mode: str | None = None, spark=None) -> dict[str, Any]:
    config.ensure_dirs()
    from src import manifest
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F
    own_spark = spark is None
    if own_spark:
        spark = config.get_spark("NYC_Taxi_Validate", mode=mode, enable_ui=False)
    checks: list[dict[str, Any]] = []
    try:
        # --- 1. Cleaned parquet for each month ---
        for month_key in (config.TRAIN_MONTH, config.TEST_MONTH, config.STREAM_MONTH):
            p = config.CLEANED_DIR / f"{month_key}_cleaned.parquet"
            exists = p.exists()
            rows = ml_eligible = 0
            has_features = False
            if exists:
                df = spark.read.parquet(str(p))
                rows = df.count()
                ml_eligible = df.filter("ml_eligible").count() if "ml_eligible" in df.columns else 0
                has_features = all(c in df.columns for c in
                                   ("pickup_hour", "day_of_week", "pickup_date", "trip_duration_min"))
            checks.append(_check(
                f"cleaned_parquet_{month_key}",
                exists and rows > 0 and has_features,
                f"path={p} rows={rows} ml_eligible={ml_eligible} features={has_features}"))

        # --- 2. Data-quality report: all 3 months + independent accounting ---
        dq_ok = False
        dq_detail = ""
        if config.DATA_QUALITY_PATH.exists():
            dq = json.loads(config.DATA_QUALITY_PATH.read_text())
            reports = dq.get("data_quality_reports", {})
            all_months = all(m in reports for m in
                             (config.TRAIN_MONTH, config.TEST_MONTH, config.STREAM_MONTH))
            accounting_ok = True
            acct_detail = []
            for m, r in reports.items():
                consistent = (r.get("original_count", 0) - r.get("business_excluded_total", 0)
                              == r.get("business_valid_count", 0))
                if not consistent:
                    accounting_ok = False
                acct_detail.append(f"{m}: {r.get('original_count')}-{r.get('business_excluded_total')}={r.get('business_valid_count')}({consistent})")
            dq_ok = all_months and accounting_ok
            dq_detail = "; ".join(acct_detail)
        checks.append(_check("data_quality_all_months_accounting", dq_ok, dq_detail))

        # --- 3. Run manifest: present + execution ID + all stages + consistency ---
        manifest_present = config.MANIFEST_PATH.exists()
        man = manifest.load_manifest() if manifest_present else {}
        exec_id = man.get("execution_id")
        checks.append(_check("manifest_present", manifest_present, str(config.MANIFEST_PATH)))
        checks.append(_check("manifest_execution_id", exec_id is not None,
                             f"execution_id={exec_id}"))

        # All required stages present (R3-05).
        stages = man.get("stages", {})
        required = manifest.required_stages()
        missing_stages = [s for s in required if s not in stages]
        checks.append(_check("manifest_all_stages_present", not missing_stages,
                             f"present={list(stages.keys())} missing={missing_stages}"))

        # Stages share the same execution ID + source (R3-05).
        consist_ok, consist_msg = manifest.stages_consistent()
        source_match = True
        source_detail = consist_msg
        if manifest_present and stages:
            first = next(iter(stages.values()))
            source_match = (first.get("use_fixture") == config.use_fixture()
                            and first.get("mode") == config.data_mode())
            source_detail = (f"{consist_msg}; current(use_fixture={config.use_fixture()},"
                             f"mode={config.data_mode()}) vs manifest(first={first.get('use_fixture')},"
                             f"{first.get('mode')})")
        checks.append(_check("manifest_stages_same_execution", consist_ok, consist_msg))
        checks.append(_check("manifest_source_matches_current",
                             manifest_present and consist_ok and source_match,
                             source_detail))

        # --- 4. ML model saved + loadable + fingerprint matches manifest ---
        model_exists = config.MODEL_PATH.exists()
        model_loads = False
        model_obj = None
        if model_exists:
            try:
                model_obj = PipelineModel.load(str(config.MODEL_PATH))
                model_loads = True
            except Exception:
                model_loads = False
        checks.append(_check("ml_model_saved_and_loadable", model_exists and model_loads,
                             f"path={config.MODEL_PATH}"))

        # Model fingerprint: current model must match the manifest's fingerprint (R3-05).
        fp_ok = False
        fp_detail = "model not loadable or no ml stage in manifest"
        if model_loads and "ml" in stages:
            from src.machine_learning import _model_fingerprint
            current_fp = _model_fingerprint(model_obj)
            manifest_fp = stages["ml"].get("model_fingerprint")
            fp_ok = current_fp == manifest_fp
            fp_detail = (f"current={current_fp} manifest={manifest_fp} "
                         f"match={fp_ok}")
        checks.append(_check("ml_model_fingerprint_matches", fp_ok, fp_detail))

        # --- 5. ML metrics finite + selected model present ---
        ml_ok = False
        ml_detail = ""
        if config.METRICS_PATH.exists():
            ml = json.loads(config.METRICS_PATH.read_text())
            tm = ml.get("final_test_metrics_february", {})
            selected = ml.get("selected_model")
            ml_ok = (selected in ("linear_regression", "random_forest")
                     and _finite(tm.get("rmse")) and _finite(tm.get("mae")) and _finite(tm.get("r2")))
            bt = ml.get("baseline_test_metrics_february", {})
            ml_ok = ml_ok and _finite(bt.get("rmse"))
            ml_detail = (f"selected={selected} test_rmse={tm.get('rmse')} "
                         f"test_r2={tm.get('r2')} baseline_test_rmse={bt.get('rmse')}")
        checks.append(_check("ml_metrics_finite_and_complete", ml_ok, ml_detail))

        # --- 6. Streaming predictions: exist + finite + unique event IDs ---
        pred_path = config.STREAM_OUTPUT_DIR / "predictions"
        pred_ok = False
        pred_detail = ""
        unique_ok = False
        finite_ok = False
        pred_count = 0
        if pred_path.exists():
            try:
                pdf = spark.read.parquet(str(pred_path))
                pred_count = pdf.count()
                pred_ok = pred_count > 0 and "prediction" in pdf.columns
                # All predictions finite (not just non-null) — R3-05.
                non_null = pdf.filter("prediction is not null").count()
                finite_count = pdf.filter(
                    "prediction is not null AND "
                    "NOT isNaN(prediction) AND "
                    "prediction != Double('Infinity') AND "
                    "prediction != Double('-Infinity')").count()
                finite_ok = finite_count == pred_count
                pred_ok = pred_ok and finite_ok
                # Unique event IDs.
                if "event_id" in pdf.columns:
                    distinct = pdf.select("event_id").distinct().count()
                    dupes = pred_count - distinct
                    unique_ok = dupes == 0
                    pred_detail = (f"count={pred_count} finite={finite_count} "
                                   f"non_null={non_null} duplicate_event_ids={dupes}")
                else:
                    pred_detail = f"count={pred_count} finite={finite_count} (no event_id col)"
            except Exception as e:
                pred_detail = f"error: {e}"
        checks.append(_check("streaming_predictions_persisted_finite", pred_ok, pred_detail))
        checks.append(_check("streaming_predictions_unique_event_ids", unique_ok, pred_detail))

        # --- 7. Predictions reconcile exactly with produced events (R3-05) ---
        recon_ok = False
        recon_detail = ""
        if config.STREAM_PROGRESS_PATH.exists() and pred_path.exists():
            try:
                sp = json.loads(config.STREAM_PROGRESS_PATH.read_text())
                cumulative = sp.get("cumulative_events_emitted", 0)
                preds = spark.read.parquet(str(pred_path)).count()
                # Exact reconciliation: predictions must equal cumulative emitted
                # events (all events from cleaned data are valid, so no gap is
                # expected). A mismatch means some events were lost or duplicated.
                recon_ok = preds == cumulative and preds > 0
                recon_detail = f"predictions={preds} cumulative_produced={cumulative} match={recon_ok}"
            except Exception as e:
                recon_detail = f"error: {e}"
        checks.append(_check("streaming_event_count_reconciliation", recon_ok, recon_detail))

        # --- 8. Predictions match recomputed predictions from saved model (R3-05) ---
        recompute_ok = False
        recompute_detail = ""
        if model_loads and pred_path.exists() and pred_count > 0:
            try:
                pdf = spark.read.parquet(str(pred_path))
                # Recompute predictions using the current saved model on the
                # feature columns from the persisted predictions.
                from src import machine_learning as ml_mod
                # Build an ML-ready DataFrame from the predictions' feature cols.
                feature_cols = ("PULocationID", "DOLocationID", "passenger_count",
                                "pickup_hour", "day_of_week")
                if all(c in pdf.columns for c in feature_cols):
                    recompute_df = pdf.select("event_id", *feature_cols)
                    recomputed = model_obj.transform(recompute_df).select(
                        "event_id", F.col("prediction").alias("recomputed_prediction"))
                    joined = pdf.select("event_id", "prediction").join(
                        recomputed, "event_id", "inner")
                    # Compare with floating-point tolerance.
                    mismatched = joined.filter(
                        F.abs(F.col("prediction") - F.col("recomputed_prediction"))
                        > F.lit(PRED_TOLERANCE)).count()
                    recompute_ok = mismatched == 0
                    recompute_detail = (f"compared={joined.count()} "
                                        f"mismatched={mismatched} "
                                        f"tolerance={PRED_TOLERANCE}")
                else:
                    recompute_detail = f"missing feature cols among {pdf.columns}"
            except Exception as e:
                recompute_detail = f"recompute error: {e}"
        checks.append(_check("streaming_predictions_match_recomputed", recompute_ok,
                             recompute_detail))

        # --- 9. Aggregate values match recomputation (R3-05) ---
        agg_path = config.STREAM_OUTPUT_DIR / "aggregates"
        agg_ok = False
        agg_detail = ""
        if agg_path.exists() and pred_path.exists():
            try:
                adf = spark.read.parquet(str(agg_path))
                agg_rows = adf.count()
                preds = spark.read.parquet(str(pred_path)).dropDuplicates(["event_id"])
                # Recompute aggregates from predictions.
                recomputed_agg = (
                    preds.groupBy(
                        F.window("tpep_pickup_datetime",
                                 f"{config.STREAM_AGG_WINDOW_MIN} minutes"),
                        F.col("PULocationID"),
                    )
                    .agg(
                        F.count("*").alias("rc_trip_count"),
                        F.round(F.avg("prediction"), 2).alias("rc_avg"),
                        F.round(F.max("prediction"), 2).alias("rc_max"),
                    )
                    .select(
                        F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"),
                        "PULocationID", "rc_trip_count", "rc_avg", "rc_max",
                    )
                )
                # Join and compare per-row values.
                joined = adf.join(recomputed_agg,
                                  ["window_start", "window_end", "PULocationID"], "inner")
                joined_count = joined.count()
                # trip_count must match exactly; avg/max with tolerance.
                value_mismatch = joined.filter(
                    (F.col("trip_count") != F.col("rc_trip_count"))
                    | (F.abs(F.col("avg_pred_duration_min") - F.col("rc_avg")) > F.lit(0.01))
                    | (F.abs(F.col("max_pred_duration_min") - F.col("rc_max")) > F.lit(0.01))
                ).count()
                trip_sum = adf.agg(F.sum("trip_count").alias("s")).first()["s"]
                pred_total = preds.count()
                # Both: per-row values match AND sum(trip_count) == predictions.
                agg_ok = agg_rows > 0 and joined_count == agg_rows and value_mismatch == 0 and trip_sum == pred_total
                agg_detail = (f"rows={agg_rows} joined={joined_count} "
                              f"value_mismatch={value_mismatch} "
                              f"sum_trip_count={trip_sum} predictions={pred_total}")
            except Exception as e:
                agg_detail = f"error: {e}"
        checks.append(_check("streaming_aggregates_match_recomputed", agg_ok, agg_detail))

        # --- 10. Multiple micro-batches (fresh runs) + drain verified ---
        stream_ok = False
        stream_detail = ""
        if config.STREAM_PROGRESS_PATH.exists():
            sp = json.loads(config.STREAM_PROGRESS_PATH.read_text())
            mb = sp.get("micro_batches_with_data", 0)
            drain = sp.get("drain_verified", False)
            stream_ok = mb >= 2 and drain
            stream_detail = f"micro_batches={mb} drain_verified={drain}"
        checks.append(_check("streaming_multiple_microbatches_and_drain", stream_ok,
                             stream_detail))

        passed = sum(1 for c in checks if c["status"] == "PASS")
        overall = passed == len(checks)
        result = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_source": config.data_source_label(),
            "overall": "PASS" if overall else "FAIL",
            "checks_passed": passed,
            "checks_total": len(checks),
            "checks": checks,
        }
        config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        with open(config.VALIDATION_REPORT_PATH, "w") as f:
            json.dump(result, f, indent=2)
        _write_markdown(result)
        print(f"[validate] overall={result['overall']} "
              f"({passed}/{len(checks)} checks) -> {config.VALIDATION_REPORT_PATH}")
        return result
    finally:
        if own_spark:
            spark.stop()


def _write_markdown(result: dict[str, Any]) -> None:
    lines = [
        "# Pipeline Output Validation Report",
        "",
        f"- Generated: {result['generated_at']}",
        f"- Data source: {result['data_source']}",
        f"- Overall: **{result['overall']}** "
        f"({result['checks_passed']}/{result['checks_total']} checks passed)",
        "",
        "| Check | Status | Detail |",
        "|---|---|---|",
    ]
    for c in result["checks"]:
        lines.append(f"| {c['name']} | {c['status']} | {c['detail']} |")
    lines.append("")
    config.VALIDATION_REPORT_MD.write_text("\n".join(lines))


def main(spark=None) -> int:
    """Entry point: exit 0 only when all checks pass, non-zero otherwise (BD-02).

    If ``spark`` is provided (e.g. from a notebook), reuses that session instead
    of creating/stopping a new one."""
    result = validate_all(spark=spark)
    return 0 if result["overall"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
