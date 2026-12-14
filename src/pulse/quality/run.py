"""CLI: run a data quality suite for a layer and date range.

``python -m pulse.quality.run --layer dwd --start 2026-12-10 --end 2026-12-13``

Exit code is non-zero when any blocking check fails, which fails the Airflow task and
stops downstream tasks from building on bad data.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, timedelta

from pulse.alerting import DataQualityError
from pulse.config import get_settings
from pulse.jobs.common import days_between, parse_date
from pulse.quality.suites import dwd_suite, dws_suite, record_and_enforce
from pulse.spark import build_spark

SUITES = {"dwd": dwd_suite, "dws": dws_suite}


def run_suite(layer: str, start: date, end: date) -> str:
    """Run one layer's suite for ``[start, end)``; raises DataQualityError on failure.

    Airflow calls this in-process so the exception type reaches the failure callback.
    """
    settings = get_settings()
    spark = build_spark(f"pulse-dq-{layer}", settings)
    try:
        results = []
        for day in days_between(start, end):
            results += SUITES[layer](spark, settings.catalog_name, day)
        return record_and_enforce(spark, settings.catalog_name, results, source=layer)
    finally:
        spark.stop()


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--layer", choices=sorted(SUITES), required=True)
    p.add_argument("--start", type=parse_date, required=True)
    p.add_argument("--end", type=parse_date, default=None)
    a = p.parse_args()
    end = a.end or a.start + timedelta(days=1)

    try:
        run_suite(a.layer, a.start, end)
    except DataQualityError as exc:
        logging.getLogger("pulse.quality").error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
