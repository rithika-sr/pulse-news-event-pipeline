"""Check suites per layer and the runner that records results and raises on failure."""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pulse.alerting import Alert, AlertSink, DataQualityError
from pulse.config import load_pipeline_config
from pulse.quality import checks as c
from pulse.quality.checks import FAIL, PASS, CheckResult
from pulse.schemas import VALID_EVENT_TYPES
from pulse.transforms.dwd import reject_reason

log = logging.getLogger(__name__)

# Column contracts: the schema check fails on a missing or retyped column and warns
# on an unexpected new one.
FCT_CONTRACT = {
    "event_id": "string",
    "event_type": "string",
    "user_id": "string",
    "article_id": "string",
    "event_ts": "timestamp",
    "event_date": "date",
    "platform": "string",
    "city": "string",
    "referrer": "string",
    "app_version": "string",
    "read_seconds": "int",
    "session_id": "string",
    "session_seq": "int",
    "ingest_ts": "timestamp",
}

FEATURES_CONTRACT = {
    "feature_date": "date",
    "user_id": "string",
    "events_1d": "bigint",
    "impressions_7d": "bigint",
    "clicks_7d": "bigint",
    "reads_7d": "bigint",
    "shares_28d": "bigint",
    "ctr_7d": "double",
    "read_seconds_7d": "bigint",
    "sessions_7d": "bigint",
    "avg_session_minutes_7d": "double",
    "active_days_7d": "int",
    "active_days_28d": "int",
    "days_since_last_active": "int",
    "top_category_28d": "string",
    "category_affinity_28d": "map<string,double>",
}


def dwd_suite(spark: SparkSession, catalog: str, day: date) -> list[CheckResult]:
    """Checks for one day of ``dwd.fct_user_event`` against ODS and the dimensions."""
    q = load_pipeline_config()["quality"]
    part = f"event_date={day}"
    t = "dwd.fct_user_event"
    fct = spark.table(f"{catalog}.{t}").filter(F.col("event_date") == F.lit(day)).cache()
    ods = spark.table(f"{catalog}.ods.user_events").filter(F.to_date("event_ts") == F.lit(day))
    valid_ods_ids = ods.filter(reject_reason().isNull()).select("event_id").distinct().count()
    quarantined = (
        spark.table(f"{catalog}.dwd.quarantine_user_event")
        .filter(F.col("event_date") == F.lit(day))
        .count()
    )
    fct_rows = fct.count()
    orphans = fct.join(spark.table(f"{catalog}.dwd.dim_article"), "article_id", "left_anti").count()
    results = [
        c.schema_matches(fct.schema, t, FCT_CONTRACT),
        c.min_rows(fct, t, part, q["min_daily_events"]),
        c.unique(fct, t, part, ["event_id"]),
        c.no_nulls(fct, t, part, ["event_id", "user_id", "article_id", "event_ts", "session_id"]),
        c.accepted_values(fct, t, part, "event_type", VALID_EVENT_TYPES),
        c.ratio_at_most(
            "quarantine_rate",
            t,
            part,
            quarantined,
            quarantined + valid_ods_ids,
            q["quarantine_rate_warn"],
            q["quarantine_rate_fail"],
        ),
        # Catches late data that reached ODS after DWD was built for this day.
        c.ratio_at_least(
            "completeness_vs_ods", t, part, fct_rows, valid_ods_ids, q["min_dwd_to_ods_ratio"]
        ),
        c.ratio_at_most("orphan_article_rate", t, part, orphans, fct_rows, 0.0, 0.01),
    ]
    fct.unpersist()
    return results


def dws_suite(spark: SparkSession, catalog: str, day: date) -> list[CheckResult]:
    """Checks for one day of the DWS tables, reconciled against DWD."""
    part = f"date={day}"
    fct = spark.table(f"{catalog}.dwd.fct_user_event").filter(F.col("event_date") == F.lit(day))
    eng_t, feat_t = "dws.article_engagement_daily", "dws.user_features_daily"
    eng = spark.table(f"{catalog}.{eng_t}").filter(F.col("event_date") == F.lit(day))
    feats = spark.table(f"{catalog}.{feat_t}").filter(F.col("feature_date") == F.lit(day)).cache()

    eng_totals = eng.agg(
        F.sum("impressions").alias("i"), F.sum("clicks").alias("c"), F.sum("reads").alias("r")
    ).first()
    fct_totals = fct.agg(
        F.sum(F.when(F.col("event_type") == "impression", 1).otherwise(0)).alias("i"),
        F.sum(F.when(F.col("event_type") == "click", 1).otherwise(0)).alias("c"),
        F.sum(F.when(F.col("event_type") == "read", 1).otherwise(0)).alias("r"),
    ).first()
    active_today = fct.select("user_id").distinct()
    missing_users = active_today.join(feats.select("user_id"), "user_id", "left_anti").count()

    results = [
        c.min_rows(eng, eng_t, part, 1),
        c.unique(eng, eng_t, part, ["event_date", "article_id"]),
        c.value_between(eng, eng_t, part, "ctr", 0.0, 1.0),
    ]
    for key, label in (("i", "impressions"), ("c", "clicks"), ("r", "reads")):
        results.append(
            c.equal_counts(
                f"reconcile_{label}_vs_dwd",
                eng_t,
                part,
                eng_totals[key] or 0,
                fct_totals[key] or 0,
            )
        )
    results += [
        c.schema_matches(feats.schema, feat_t, FEATURES_CONTRACT),
        c.unique(feats, feat_t, part, ["feature_date", "user_id"]),
        c.value_between(feats, feat_t, part, "ctr_7d", 0.0, 1.0),
        c.value_between(feats, feat_t, part, "active_days_28d", 1, 28),
        CheckResult(
            feat_t,
            part,
            "active_users_have_features",
            PASS if missing_users == 0 else FAIL,
            missing_users,
            0,
            f"{missing_users} users active today without a feature row",
        ),
    ]
    feats.unpersist()
    return results


def record_and_enforce(
    spark: SparkSession,
    catalog: str,
    results: list[CheckResult],
    source: str,
    sink: AlertSink | None = None,
) -> str:
    """Write results to ``ops.dq_results``, alert on warn/fail, raise if anything failed.

    Returns:
        The run id shared by all rows written for this suite run.
    """
    run_id = str(uuid.uuid4())
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = [(run_id, now, *r.as_row().values()) for r in results]
    spark.createDataFrame(
        rows,
        "run_id string, checked_at timestamp, table_name string, partition_key string, "
        "check_name string, status string, observed double, threshold double, message string",
    ).writeTo(f"{catalog}.ops.dq_results").append()

    for r in results:
        log.info(
            "dq %-8s %s %s %s: %s", r.status, r.table_name, r.partition_key, r.check_name, r.message
        )
    bad = [r for r in results if r.status != PASS]
    if bad:
        sink = sink or AlertSink()
        failed = [r for r in bad if r.status == FAIL]
        sink.send(
            Alert(
                severity="critical" if failed else "warning",
                source=f"dq:{source}",
                title=f"{len(failed)} failed, {len(bad) - len(failed)} warning checks",
                details={"run_id": run_id, "checks": [r.as_row() for r in bad]},
            )
        )
        if failed:
            names = ", ".join(f"{r.table_name}.{r.check_name}" for r in failed)
            raise DataQualityError(f"data quality checks failed: {names} (run_id={run_id})")
    return run_id
