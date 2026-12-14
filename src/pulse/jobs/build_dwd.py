"""Build ``dwd.fct_user_event`` and ``dwd.quarantine_user_event`` for a date range.

Idempotent: the target date range is replaced as a whole (Iceberg overwrite by filter),
so re-running a day, or backfilling a range, always converges to the same table state.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pulse.config import get_settings, load_pipeline_config
from pulse.jobs.common import date_range_args
from pulse.spark import build_spark
from pulse.tables import create_all
from pulse.transforms.dwd import build_fct_user_event

log = logging.getLogger("pulse.jobs.build_dwd")


def _bounds(start: date, end: date) -> tuple[datetime, datetime]:
    return datetime.combine(start, time.min), datetime.combine(end, time.min)


def build_dwd(spark: SparkSession, catalog: str, start: date, end: date) -> dict[str, int]:
    """Rebuild DWD for ``[start, end)`` from ODS and return row counts."""
    gap = load_pipeline_config()["pipeline"]["session_gap_minutes"]
    lo, hi = _bounds(start, end)
    ods = spark.table(f"{catalog}.ods.user_events").filter(
        (F.col("event_ts") >= F.lit(lo)) & (F.col("event_ts") < F.lit(hi))
    )
    fct, quarantine = build_fct_user_event(ods, gap)
    fct = fct.cache()
    in_range = (F.col("event_date") >= F.lit(start)) & (F.col("event_date") < F.lit(end))

    fct.sortWithinPartitions("event_date", "user_id").writeTo(
        f"{catalog}.dwd.fct_user_event"
    ).overwrite(in_range)
    quarantine.writeTo(f"{catalog}.dwd.quarantine_user_event").overwrite(in_range)

    stats = {
        "ods_rows": ods.count(),
        "fct_rows": fct.count(),
        "quarantine_rows": spark.table(f"{catalog}.dwd.quarantine_user_event")
        .filter(in_range)
        .count(),
    }
    fct.unpersist()
    log.info("dwd %s..%s built: %s", start, end - timedelta(days=1), stats)
    return stats


def main() -> None:
    """CLI entry point: ``python -m pulse.jobs.build_dwd --start D [--end D]``."""
    args = date_range_args(__doc__ or "")
    settings = get_settings()
    spark = build_spark("pulse-build-dwd", settings)
    create_all(spark, settings.catalog_name)
    build_dwd(spark, settings.catalog_name, args.start, args.end)
    spark.stop()


if __name__ == "__main__":
    main()
