"""Spark Structured Streaming job: Kafka ``user_events`` -> Iceberg ``ods.user_events``.

Delivery semantics: the Iceberg sink commits each micro-batch atomically and records the
batch id with the Kafka offsets in the checkpoint, so a restart neither loses nor
re-writes a batch. Duplicates that the *producer* created (retries) are kept in ODS on
purpose and removed in DWD, so ODS stays a faithful record of what arrived.
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from pulse.config import get_settings
from pulse.schemas import EVENT_JSON_SCHEMA, ODS_COLUMNS
from pulse.spark import build_spark
from pulse.tables import create_all

log = logging.getLogger("pulse.streaming")


def _parse_ts(col: Column) -> Column:
    return F.to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSX")


def parse_events(raw: DataFrame) -> DataFrame:
    """Turn raw Kafka records into ODS rows.

    Args:
        raw: DataFrame with the Kafka source columns (``value``, ``partition``,
            ``offset``, ``timestamp``).

    Returns:
        DataFrame with exactly :data:`pulse.schemas.ODS_COLUMNS`. Messages that are not
        valid JSON keep their text in ``raw_payload`` so nothing is silently dropped.
    """
    value = F.col("value").cast("string")
    parsed = F.from_json(value, EVENT_JSON_SCHEMA)
    df = raw.select(
        parsed.alias("e"),
        value.alias("_value"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
    )
    return df.select(
        F.col("e.event_id").alias("event_id"),
        F.col("e.event_type").alias("event_type"),
        F.col("e.user_id").alias("user_id"),
        F.col("e.article_id").alias("article_id"),
        _parse_ts(F.col("e.event_ts")).alias("event_ts"),
        F.col("e.platform").alias("platform"),
        F.col("e.city").alias("city"),
        F.col("e.referrer").alias("referrer"),
        F.col("e.app_version").alias("app_version"),
        F.col("e.read_seconds").alias("read_seconds"),
        F.when(F.col("e.event_id").isNull(), F.col("_value")).alias("raw_payload"),
        "kafka_partition",
        "kafka_offset",
        "kafka_ts",
        F.current_timestamp().alias("ingest_ts"),
    ).select(*ODS_COLUMNS)


class ProgressLogger(StreamingQueryListener):
    """Logs one line per micro-batch: rows, throughput and batch duration."""

    def onQueryStarted(self, event) -> None:  # noqa: N802 (Spark API name)
        log.info("query started id=%s", event.id)

    def onQueryProgress(self, event) -> None:  # noqa: N802
        p = event.progress
        log.info(
            "batch=%d rows=%d input_rows_per_s=%.0f processed_rows_per_s=%.0f batch_ms=%s",
            p.batchId,
            p.numInputRows,
            p.inputRowsPerSecond,
            p.processedRowsPerSecond,
            p.durationMs.get("triggerExecution"),
        )

    def onQueryIdle(self, event) -> None:  # noqa: N802
        pass

    def onQueryTerminated(self, event) -> None:  # noqa: N802
        log.info("query terminated id=%s exception=%s", event.id, event.exception)


def run(trigger_seconds: int, max_offsets_per_trigger: int, available_now: bool) -> None:
    """Start the streaming query and block until it stops."""
    settings = get_settings()
    spark = build_spark("pulse-ods-stream", settings)
    create_all(spark, settings.catalog_name)
    spark.streams.addListener(ProgressLogger())
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", settings.kafka_topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )
    writer = (
        parse_events(raw)
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", settings.checkpoint_dir)
        # Rows in a micro-batch are not sorted by hour; fanout keeps one open file per
        # partition instead of requiring a sort before the write.
        .option("fanout-enabled", "true")
        .queryName("ods_user_events")
    )
    writer = (
        writer.trigger(availableNow=True)
        if available_now
        else writer.trigger(processingTime=f"{trigger_seconds} seconds")
    )
    query = writer.toTable(f"{settings.catalog_name}.ods.user_events")
    log.info("streaming query started: %s", query.id)
    query.awaitTermination()


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--trigger-seconds", type=int, default=30)
    p.add_argument("--max-offsets-per-trigger", type=int, default=200_000)
    p.add_argument("--available-now", action="store_true", help="drain the topic once, then exit")
    a = p.parse_args()
    run(a.trigger_seconds, a.max_offsets_per_trigger, a.available_now)


if __name__ == "__main__":
    main()
