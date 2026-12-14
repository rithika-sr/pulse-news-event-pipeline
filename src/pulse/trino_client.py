"""Thin Trino client used by the freshness monitor, alerting and reporting scripts."""

from __future__ import annotations

from typing import Any

import trino

from pulse.config import Settings, get_settings


def connect(settings: Settings | None = None) -> trino.dbapi.Connection:
    """Open a Trino connection to the lake catalog."""
    s = settings or get_settings()
    return trino.dbapi.connect(
        host=s.trino_host,
        port=s.trino_port,
        user=s.trino_user,
        catalog=s.catalog_name,
        schema="ops",
        request_timeout=60,
    )


def query(sql: str, params: list[Any] | None = None, settings: Settings | None = None) -> list:
    """Run one statement and return all rows."""
    conn = connect(settings)
    try:
        cur = conn.cursor()
        cur.execute(sql, params) if params else cur.execute(sql)
        return cur.fetchall()
    finally:
        conn.close()
