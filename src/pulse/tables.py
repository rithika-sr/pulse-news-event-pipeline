"""Iceberg table definitions for every layer.

Layers follow the ODS / DWD / DWS convention:

* **ODS** (operational data store): raw events exactly as they arrived from Kafka, plus
  Kafka coordinates for lineage. Append-only.
* **DWD** (data warehouse detail): cleaned, deduplicated, sessionized events and the
  conformed dimensions.
* **DWS** (data warehouse summary): daily aggregates and user-level features.
* **ops**: data quality results and alerts, queryable like any other table.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

COMMON_PROPS = (
    "'format-version'='2', "
    "'write.parquet.compression-codec'='zstd', "
    "'write.metadata.delete-after-commit.enabled'='true', "
    "'write.metadata.previous-versions-max'='50'"
)

NAMESPACES = ("ods", "dwd", "dws", "ops")

DDL: dict[str, str] = {
    "ods.user_events": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.ods.user_events (
            event_id STRING,
            event_type STRING,
            user_id STRING,
            article_id STRING,
            event_ts TIMESTAMP,
            platform STRING,
            city STRING,
            referrer STRING,
            app_version STRING,
            read_seconds INT,
            raw_payload STRING COMMENT 'set only when the message could not be parsed',
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_ts TIMESTAMP,
            ingest_ts TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (hours(event_ts))
        TBLPROPERTIES ({COMMON_PROPS}, 'write.distribution-mode'='none')
    """,
    "dwd.fct_user_event": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.dwd.fct_user_event (
            event_id STRING,
            event_type STRING,
            user_id STRING,
            article_id STRING,
            event_ts TIMESTAMP,
            event_date DATE,
            platform STRING,
            city STRING,
            referrer STRING,
            app_version STRING,
            read_seconds INT,
            session_id STRING,
            session_seq INT COMMENT 'position of the event within its session, from 1',
            ingest_ts TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "dwd.quarantine_user_event": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.dwd.quarantine_user_event (
            event_id STRING,
            event_type STRING,
            user_id STRING,
            article_id STRING,
            event_ts TIMESTAMP,
            event_date DATE,
            raw_payload STRING,
            reject_reason STRING,
            ingest_ts TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "dwd.dim_user": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.dwd.dim_user (
            user_id STRING,
            home_city STRING,
            platform STRING,
            signup_date DATE
        ) USING iceberg
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "dwd.dim_article": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.dwd.dim_article (
            article_id STRING,
            title STRING,
            category STRING,
            city STRING,
            publish_ts TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "dws.article_engagement_daily": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.dws.article_engagement_daily (
            event_date DATE,
            article_id STRING,
            category STRING,
            article_city STRING,
            impressions BIGINT,
            clicks BIGINT,
            reads BIGINT,
            shares BIGINT,
            unique_users BIGINT,
            ctr DOUBLE,
            read_rate DOUBLE COMMENT 'reads / clicks',
            avg_read_seconds DOUBLE,
            total_read_seconds BIGINT
        ) USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "dws.user_features_daily": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.dws.user_features_daily (
            feature_date DATE,
            user_id STRING,
            events_1d BIGINT,
            impressions_7d BIGINT,
            clicks_7d BIGINT,
            reads_7d BIGINT,
            shares_28d BIGINT,
            ctr_7d DOUBLE,
            read_seconds_7d BIGINT,
            sessions_7d BIGINT,
            avg_session_minutes_7d DOUBLE,
            active_days_7d INT,
            active_days_28d INT,
            days_since_last_active INT,
            top_category_28d STRING,
            category_affinity_28d MAP<STRING, DOUBLE>
        ) USING iceberg
        PARTITIONED BY (feature_date)
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "ops.dq_results": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.ops.dq_results (
            run_id STRING,
            checked_at TIMESTAMP,
            table_name STRING,
            partition_key STRING,
            check_name STRING,
            status STRING COMMENT 'pass | warn | fail',
            observed DOUBLE,
            threshold DOUBLE,
            message STRING
        ) USING iceberg
        PARTITIONED BY (days(checked_at))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    "ops.alerts": f"""
        CREATE TABLE IF NOT EXISTS {{c}}.ops.alerts (
            alert_id STRING,
            alert_ts TIMESTAMP,
            severity STRING COMMENT 'warning | critical',
            source STRING,
            title STRING,
            details STRING
        ) USING iceberg
        PARTITIONED BY (days(alert_ts))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
}


def create_all(spark: SparkSession, catalog: str = "lake") -> None:
    """Create every namespace and table if it does not exist yet (idempotent)."""
    for ns in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{ns}")
    for ddl in DDL.values():
        spark.sql(ddl.format(c=catalog))
