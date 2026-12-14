"""ODS -> DWD: validate, deduplicate and sessionize raw events."""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pulse.schemas import VALID_EVENT_TYPES

FCT_COLUMNS: tuple[str, ...] = (
    "event_id",
    "event_type",
    "user_id",
    "article_id",
    "event_ts",
    "event_date",
    "platform",
    "city",
    "referrer",
    "app_version",
    "read_seconds",
    "session_id",
    "session_seq",
    "ingest_ts",
)

QUARANTINE_COLUMNS: tuple[str, ...] = (
    "event_id",
    "event_type",
    "user_id",
    "article_id",
    "event_ts",
    "event_date",
    "raw_payload",
    "reject_reason",
    "ingest_ts",
)


def reject_reason(valid_event_types: Sequence[str] = VALID_EVENT_TYPES) -> F.Column:
    """Column expression naming the first contract rule a row breaks, or null if valid."""
    c = F.col
    return (
        F.when(c("event_id").isNull(), F.lit("unparseable_or_missing_event_id"))
        .when(c("event_ts").isNull(), F.lit("missing_event_ts"))
        .when(c("user_id").isNull(), F.lit("missing_user_id"))
        .when(c("article_id").isNull(), F.lit("missing_article_id"))
        .when(~c("event_type").isin(*valid_event_types), F.lit("invalid_event_type"))
        .when(
            (c("event_type") == "read") & (c("read_seconds").isNull() | (c("read_seconds") <= 0)),
            F.lit("invalid_read_seconds"),
        )
    )


def split_valid(ods: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split ODS rows into valid rows and quarantined rows (with ``reject_reason``)."""
    tagged = ods.withColumn("reject_reason", reject_reason()).withColumn(
        "event_date", F.to_date("event_ts")
    )
    valid = tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected = tagged.filter(F.col("reject_reason").isNotNull()).select(*QUARANTINE_COLUMNS)
    return valid, rejected


def dedupe(events: DataFrame) -> DataFrame:
    """Keep the first-ingested copy of each ``event_id``.

    Duplicates come from producer retries: same ``event_id`` and payload, different
    Kafka offsets. Ordering by ``ingest_ts`` then offset makes the choice deterministic.
    """
    order = [F.col("ingest_ts").asc_nulls_last()]
    if "kafka_offset" in events.columns:
        order.append(F.col("kafka_offset").asc_nulls_last())
    w = Window.partitionBy("event_id").orderBy(*order)
    return events.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def sessionize(events: DataFrame, gap_minutes: int) -> DataFrame:
    """Assign ``session_id`` and ``session_seq`` using an inactivity gap.

    A new session starts when a user's previous event is more than ``gap_minutes`` earlier.
    Sessions are cut at midnight UTC (the window is per user per ``event_date``). That keeps
    every day independent, so reprocessing one day never changes another day's sessions
    and backfills give the same answer as the daily run.
    """
    by_user_day = Window.partitionBy("user_id", "event_date").orderBy("event_ts", "event_id")
    prev_ts = F.lag("event_ts").over(by_user_day)
    gap_s = F.col("event_ts").cast("double") - prev_ts.cast("double")
    is_new = F.when(prev_ts.isNull() | (gap_s > gap_minutes * 60), 1).otherwise(0)
    running = by_user_day.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    df = events.withColumn("_is_new", is_new).withColumn(
        "_session_num", F.sum("_is_new").over(running)
    )
    by_session = Window.partitionBy("user_id", "event_date", "_session_num")
    session_start = F.min("event_ts").over(by_session)
    session_id = F.substring(
        F.sha2(F.concat_ws("|", F.col("user_id"), session_start.cast("string")), 256), 1, 32
    )
    seq = F.row_number().over(by_session.orderBy("event_ts", "event_id"))
    return (
        df.withColumn("session_id", session_id)
        .withColumn("session_seq", seq)
        .drop("_is_new", "_session_num")
    )


def build_fct_user_event(ods: DataFrame, gap_minutes: int) -> tuple[DataFrame, DataFrame]:
    """Full ODS -> DWD transform.

    Returns:
        ``(fct_user_event, quarantine)`` DataFrames with the DWD table schemas.
    """
    valid, rejected = split_valid(ods)
    fct = sessionize(dedupe(valid), gap_minutes).select(*FCT_COLUMNS)
    return fct, rejected
