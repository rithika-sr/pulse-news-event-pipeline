"""The event contract shared by the generator, the stream parser and the checks."""

from __future__ import annotations

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

EVENT_JSON_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("user_id", StringType()),
        StructField("article_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("platform", StringType()),
        StructField("city", StringType()),
        StructField("referrer", StringType()),
        StructField("app_version", StringType()),
        StructField("read_seconds", IntegerType()),
    ]
)

VALID_EVENT_TYPES: tuple[str, ...] = ("impression", "click", "read", "share")

ODS_COLUMNS: tuple[str, ...] = (
    "event_id",
    "event_type",
    "user_id",
    "article_id",
    "event_ts",
    "platform",
    "city",
    "referrer",
    "app_version",
    "read_seconds",
    "raw_payload",
    "kafka_partition",
    "kafka_offset",
    "kafka_ts",
    "ingest_ts",
)
