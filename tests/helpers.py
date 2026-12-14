"""Small builders for transform tests."""

from __future__ import annotations

from datetime import datetime

ODS_DDL = (
    "event_id string, event_type string, user_id string, article_id string, "
    "event_ts timestamp, platform string, city string, referrer string, app_version string, "
    "read_seconds int, raw_payload string, kafka_partition int, kafka_offset long, "
    "kafka_ts timestamp, ingest_ts timestamp"
)


def ts(s: str) -> datetime:
    """'2026-12-10 08:00:00' -> naive datetime (tests run with TZ=UTC)."""
    return datetime.fromisoformat(s)


def ods_row(
    event_id: str | None,
    event_type: str,
    user_id: str | None,
    event_ts: str | None,
    article_id: str | None = "a1",
    read_seconds: int | None = None,
    offset: int = 0,
    ingest_ts: str = "2026-12-10 23:59:00",
    raw_payload: str | None = None,
) -> tuple:
    """One ODS row as a tuple matching ``ODS_DDL``."""
    return (
        event_id,
        event_type,
        user_id,
        article_id,
        ts(event_ts) if event_ts else None,
        "ios",
        "Austin",
        "feed",
        "5.14.0",
        read_seconds,
        raw_payload,
        0,
        offset,
        ts(ingest_ts),
        ts(ingest_ts),
    )
