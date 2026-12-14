"""DWD -> DWS: daily article engagement and user-level features."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _count_type(event_type: str) -> F.Column:
    return F.sum(F.when(F.col("event_type") == event_type, 1).otherwise(0))


def _safe_div(num: F.Column, den: F.Column) -> F.Column:
    return F.when(den > 0, num / den)


def article_engagement_daily(fct: DataFrame, dim_article: DataFrame) -> DataFrame:
    """Per article per day: funnel counts, unique users, CTR, read rate and dwell time."""
    agg = fct.groupBy("event_date", "article_id").agg(
        _count_type("impression").alias("impressions"),
        _count_type("click").alias("clicks"),
        _count_type("read").alias("reads"),
        _count_type("share").alias("shares"),
        F.countDistinct("user_id").alias("unique_users"),
        F.sum(F.when(F.col("event_type") == "read", F.col("read_seconds")))
        .cast("bigint")
        .alias("total_read_seconds"),
    )
    dims = dim_article.select("article_id", "category", F.col("city").alias("article_city"))
    return (
        agg.join(dims, "article_id", "left")
        .withColumn("ctr", _safe_div(F.col("clicks"), F.col("impressions")))
        .withColumn("read_rate", _safe_div(F.col("reads"), F.col("clicks")))
        .withColumn("avg_read_seconds", _safe_div(F.col("total_read_seconds"), F.col("reads")))
        .select(
            "event_date",
            "article_id",
            "category",
            "article_city",
            "impressions",
            "clicks",
            "reads",
            "shares",
            "unique_users",
            "ctr",
            "read_rate",
            "avg_read_seconds",
            F.coalesce("total_read_seconds", F.lit(0)).cast("bigint").alias("total_read_seconds"),
        )
    )


def user_daily_activity(fct: DataFrame) -> DataFrame:
    """One row per user per active day with counts, read time and session totals."""
    sessions = fct.groupBy("user_id", "event_date", "session_id").agg(
        (F.max("event_ts").cast("double") - F.min("event_ts").cast("double")).alias("session_s")
    )
    per_session = sessions.groupBy("user_id", "event_date").agg(
        F.count("*").alias("sessions"), F.sum("session_s").alias("session_seconds")
    )
    counts = fct.groupBy("user_id", "event_date").agg(
        F.count("*").alias("events"),
        _count_type("impression").alias("impressions"),
        _count_type("click").alias("clicks"),
        _count_type("read").alias("reads"),
        _count_type("share").alias("shares"),
        F.coalesce(F.sum(F.when(F.col("event_type") == "read", F.col("read_seconds"))), F.lit(0))
        .cast("bigint")
        .alias("read_seconds"),
    )
    return counts.join(per_session, ["user_id", "event_date"])


def _spread_to_feature_dates(df: DataFrame, start: date, end: date, lookback: int) -> DataFrame:
    """Copy each activity row onto every feature date whose lookback window contains it.

    A row for activity day ``d`` contributes to feature dates ``d .. d + lookback - 1``.
    Exploding once and then grouping by feature date computes every window in one pass,
    instead of re-reading the source once per feature date.
    """
    feature_dates = F.sequence(F.col("event_date"), F.date_add("event_date", lookback - 1))
    return (
        df.withColumn("feature_date", F.explode(feature_dates))
        .filter((F.col("feature_date") >= F.lit(start)) & (F.col("feature_date") < F.lit(end)))
        .withColumn("days_ago", F.datediff("feature_date", "event_date"))
    )


def user_features_daily(
    fct: DataFrame,
    dim_article: DataFrame,
    start: date,
    end: date,
    lookback_days: int = 28,
) -> DataFrame:
    """User-level features for each ``feature_date`` in ``[start, end)``.

    ``fct`` must cover ``[start - (lookback_days - 1), end)``. A user gets a row on a
    feature date when they were active at least once in the trailing ``lookback_days``.
    All windows end on and include the feature date.
    """
    daily = _spread_to_feature_dates(user_daily_activity(fct), start, end, lookback_days)

    def last(n: int, col: str) -> F.Column:
        return F.sum(F.when(F.col("days_ago") < n, F.col(col)).otherwise(0))

    feats = daily.groupBy("feature_date", "user_id").agg(
        last(1, "events").cast("bigint").alias("events_1d"),
        last(7, "impressions").cast("bigint").alias("impressions_7d"),
        last(7, "clicks").cast("bigint").alias("clicks_7d"),
        last(7, "reads").cast("bigint").alias("reads_7d"),
        last(lookback_days, "shares").cast("bigint").alias("shares_28d"),
        last(7, "read_seconds").cast("bigint").alias("read_seconds_7d"),
        last(7, "sessions").cast("bigint").alias("sessions_7d"),
        last(7, "session_seconds").alias("_session_seconds_7d"),
        F.sum(F.when(F.col("days_ago") < 7, 1).otherwise(0)).cast("int").alias("active_days_7d"),
        F.count("*").cast("int").alias("active_days_28d"),
        F.min("days_ago").cast("int").alias("days_since_last_active"),
    )
    feats = (
        feats.withColumn("ctr_7d", _safe_div(F.col("clicks_7d"), F.col("impressions_7d")))
        .withColumn(
            "avg_session_minutes_7d",
            _safe_div(F.col("_session_seconds_7d") / 60, F.col("sessions_7d")),
        )
        .drop("_session_seconds_7d")
    )

    clicks_by_cat = (
        fct.filter(F.col("event_type") == "click")
        .join(dim_article.select("article_id", "category"), "article_id")
        .groupBy("user_id", "event_date", "category")
        .agg(F.count("*").alias("clicks"))
    )
    cat = (
        _spread_to_feature_dates(clicks_by_cat, start, end, lookback_days)
        .groupBy("feature_date", "user_id", "category")
        .agg(F.sum("clicks").alias("clicks"))
    )
    affinity = cat.groupBy("feature_date", "user_id").agg(
        F.sum("clicks").alias("_total"),
        F.collect_list(F.struct("category", "clicks")).alias("_cats"),
        # On a tie the alphabetically last category wins, so the result is deterministic.
        F.max(F.struct("clicks", F.col("category"))).getField("category").alias("top_category_28d"),
    )
    affinity = affinity.select(
        "feature_date",
        "user_id",
        "top_category_28d",
        F.map_from_entries(
            F.transform(
                "_cats",
                lambda s: F.struct(
                    s.getField("category"), F.round(s.getField("clicks") / F.col("_total"), 4)
                ),
            )
        ).alias("category_affinity_28d"),
    )
    return feats.join(affinity, ["feature_date", "user_id"], "left").select(
        "feature_date",
        "user_id",
        "events_1d",
        "impressions_7d",
        "clicks_7d",
        "reads_7d",
        "shares_28d",
        "ctr_7d",
        "read_seconds_7d",
        "sessions_7d",
        "avg_session_minutes_7d",
        "active_days_7d",
        "active_days_28d",
        "days_since_last_active",
        "top_category_28d",
        "category_affinity_28d",
    )
