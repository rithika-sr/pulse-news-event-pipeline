"""Iceberg table maintenance: compact one day of ODS, expire old snapshots.

Streaming writes one small file per partition per micro-batch, so a day of ODS ends up
with hundreds of small files. Compacting a closed day (after the late-arrival window)
rewrites them into a few large files without blocking the stream, because the stream
only appends to the current hours and Iceberg commits are optimistic.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, time, timedelta

from pyspark.sql import SparkSession

from pulse.config import get_settings
from pulse.jobs.common import date_range_args
from pulse.spark import build_spark

log = logging.getLogger("pulse.jobs.maintenance")

TABLES = (
    "ods.user_events",
    "dwd.fct_user_event",
    "dwd.quarantine_user_event",
    "dws.article_engagement_daily",
    "dws.user_features_daily",
    "ops.dq_results",
    "ops.alerts",
)


def _ods_file_count(spark: SparkSession, catalog: str, day: date) -> int:
    lo = datetime.combine(day, time.min)
    hi = lo + timedelta(days=1)
    return (
        spark.table(f"{catalog}.ods.user_events.files")
        .filter(f"readable_metrics.event_ts.lower_bound >= TIMESTAMP '{lo}'")
        .filter(f"readable_metrics.event_ts.lower_bound < TIMESTAMP '{hi}'")
        .count()
    )


def compact_ods_day(spark: SparkSession, catalog: str, day: date) -> dict[str, int]:
    """Rewrite small ODS files for ``day`` into larger ones."""
    lo = datetime.combine(day, time.min)
    hi = lo + timedelta(days=1)
    before = _ods_file_count(spark, catalog, day)
    where = f"event_ts >= TIMESTAMP '{lo}' AND event_ts < TIMESTAMP '{hi}'"
    spark.sql(
        f"CALL {catalog}.system.rewrite_data_files("
        f"table => 'ods.user_events', where => \"{where}\", "
        "options => map('min-input-files', '2'))"
    ).collect()
    after = _ods_file_count(spark, catalog, day)
    log.info("compacted ods %s: %d -> %d data files", day, before, after)
    return {"files_before": before, "files_after": after}


def expire_snapshots(spark: SparkSession, catalog: str, retain_hours: int = 72) -> None:
    """Expire snapshots older than ``retain_hours`` on every table (keeps the last 10)."""
    cutoff = (datetime.now(UTC) - timedelta(hours=retain_hours)).strftime("%Y-%m-%d %H:%M:%S")
    for table in TABLES:
        spark.sql(
            f"CALL {catalog}.system.expire_snapshots(table => '{table}', "
            f"older_than => TIMESTAMP '{cutoff}', retain_last => 10)"
        ).collect()
    spark.sql(f"CALL {catalog}.system.rewrite_manifests('ods.user_events')").collect()
    log.info("expired snapshots older than %s on %d tables", cutoff, len(TABLES))


def main() -> None:
    """CLI entry point: ``python -m pulse.jobs.maintenance --start D [--end D]``."""
    args = date_range_args(__doc__ or "")
    settings = get_settings()
    spark = build_spark("pulse-maintenance", settings)
    day = args.start
    while day < args.end:
        compact_ods_day(spark, settings.catalog_name, day)
        day += timedelta(days=1)
    expire_snapshots(spark, settings.catalog_name)
    spark.stop()


if __name__ == "__main__":
    main()
