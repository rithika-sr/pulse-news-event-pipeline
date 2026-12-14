"""Shared helpers for batch job CLIs."""

from __future__ import annotations

import argparse
import logging
from datetime import date, datetime, timedelta


def parse_date(value: str) -> date:
    """Parse ``YYYY-MM-DD``."""
    return datetime.strptime(value, "%Y-%m-%d").date()


def date_range_args(description: str) -> argparse.Namespace:
    """Parse ``--start`` (inclusive) and ``--end`` (exclusive, defaults to start + 1 day)."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--start", type=parse_date, required=True, help="first date, inclusive")
    p.add_argument("--end", type=parse_date, default=None, help="last date, exclusive")
    args = p.parse_args()
    if args.end is None:
        args.end = args.start + timedelta(days=1)
    if args.end <= args.start:
        p.error("--end must be after --start")
    return args


def days_between(start: date, end: date) -> list[date]:
    """All dates in ``[start, end)``."""
    return [start + timedelta(days=i) for i in range((end - start).days)]
