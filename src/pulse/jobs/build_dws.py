"""Build ``dws.article_engagement_daily`` and ``dws.user_features_daily`` for a date range.

User features need a trailing window, so the job reads DWD from
``start - (lookback - 1)`` but only writes feature dates inside ``[start, end)``.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pulse.config import get_settings, load_pipeline_config
from pulse.jobs.common import date_range_args
from pulse.spark import build_spark
from pulse.tables import create_all
from pulse.transforms.dws import article_engagement_daily, user_features_daily

log = logging.getLogger("pulse.jobs.build_dws")


def build_dws(spark: SparkSession, catalog: str, start: date, end: date) -> dict[str, int]:
    """Rebuild DWS for ``[start, end)`` and return row counts."""
    lookback = load_pipeline_config()["pipeline"]["feature_lookback_days"]
    fct_all = spark.table(f"{catalog}.dwd.fct_user_event")
    dim_article = spark.table(f"{catalog}.dwd.dim_article")

    in_range = (F.col("event_date") >= F.lit(start)) & (F.col("event_date") < F.lit(end))
    engagement = article_engagement_daily(fct_all.filter(in_range), dim_article)
    engagement.writeTo(f"{catalog}.dws.article_engagement_daily").overwrite(in_range)

    window_start = start - timedelta(days=lookback - 1)
    fct_window = fct_all.filter(
        (F.col("event_date") >= F.lit(window_start)) & (F.col("event_date") < F.lit(end))
    )
    features = user_features_daily(fct_window, dim_article, start, end, lookback)
    feat_range = (F.col("feature_date") >= F.lit(start)) & (F.col("feature_date") < F.lit(end))
    features.writeTo(f"{catalog}.dws.user_features_daily").overwrite(feat_range)

    stats = {
        "article_engagement_rows": spark.table(f"{catalog}.dws.article_engagement_daily")
        .filter(in_range)
        .count(),
        "user_feature_rows": spark.table(f"{catalog}.dws.user_features_daily")
        .filter(feat_range)
        .count(),
    }
    log.info("dws %s..%s built: %s", start, end - timedelta(days=1), stats)
    return stats


def main() -> None:
    """CLI entry point: ``python -m pulse.jobs.build_dws --start D [--end D]``."""
    args = date_range_args(__doc__ or "")
    settings = get_settings()
    spark = build_spark("pulse-build-dws", settings)
    create_all(spark, settings.catalog_name)
    build_dws(spark, settings.catalog_name, args.start, args.end)
    spark.stop()


if __name__ == "__main__":
    main()
