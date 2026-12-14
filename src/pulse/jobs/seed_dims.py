"""Create all tables and load the user and article dimensions from the seeded catalog."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampType

from pulse.config import get_settings, load_pipeline_config
from pulse.generator.catalog import build_articles, build_users
from pulse.spark import build_spark
from pulse.tables import create_all

log = logging.getLogger("pulse.jobs.seed_dims")

USER_SCHEMA = StructType(
    [
        StructField("user_id", StringType()),
        StructField("home_city", StringType()),
        StructField("platform", StringType()),
        StructField("signup_date", DateType()),
    ]
)
ARTICLE_SCHEMA = StructType(
    [
        StructField("article_id", StringType()),
        StructField("title", StringType()),
        StructField("category", StringType()),
        StructField("city", StringType()),
        StructField("publish_ts", TimestampType()),
    ]
)


def seed_dims(spark: SparkSession, catalog: str, n_users: int, n_articles: int) -> None:
    """Overwrite ``dwd.dim_user`` and ``dwd.dim_article`` from the generator catalog."""
    cfg = load_pipeline_config()["generator"]
    users = build_users(n_users, cfg["categories"], cfg["platforms"], cfg["seed"])
    articles = build_articles(n_articles, cfg["categories"], cfg["seed"])
    spark.createDataFrame(
        [(u.user_id, u.home_city, u.platform, u.signup_date) for u in users], USER_SCHEMA
    ).writeTo(f"{catalog}.dwd.dim_user").overwritePartitions()
    spark.createDataFrame(
        [(a.article_id, a.title, a.category, a.city, a.publish_ts) for a in articles],
        ARTICLE_SCHEMA,
    ).writeTo(f"{catalog}.dwd.dim_article").overwritePartitions()
    log.info("seeded %d users and %d articles", len(users), len(articles))


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    cfg = load_pipeline_config()["generator"]
    spark = build_spark("pulse-seed-dims", settings)
    create_all(spark, settings.catalog_name)
    seed_dims(spark, settings.catalog_name, cfg["n_users"], cfg["n_articles"])
    spark.stop()


if __name__ == "__main__":
    main()
