"""Alerts: always recorded in ``lake.ops.alerts``; optionally pushed to a webhook.

Writing alerts to a table means alert history is queryable through Trino next to the
data it is about. The webhook (Slack-compatible ``{"text": ...}``) is for humans.
Sending an alert never raises: a broken alert channel must not hide the original error.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass, field
from typing import Any

import requests

from pulse.config import Settings, get_settings

log = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    """Raised when a blocking data quality check fails. Alerts were already sent."""


@dataclass
class Alert:
    """One alert event."""

    severity: str  # "warning" | "critical"
    source: str  # e.g. "dq:dwd.fct_user_event" or "airflow:pulse_daily.build_dwd"
    title: str
    details: dict[str, Any] = field(default_factory=dict)
    alert_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def as_text(self) -> str:
        """Human-readable one-liner for chat webhooks."""
        return f"[{self.severity.upper()}] {self.source}: {self.title}"


class AlertSink:
    """Delivers alerts to the ops table (via Trino) and an optional webhook."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()

    def _write_table(self, alert: Alert) -> None:
        from pulse.trino_client import query

        query(
            "INSERT INTO lake.ops.alerts "
            "(alert_id, alert_ts, severity, source, title, details) "
            "VALUES (?, current_timestamp, ?, ?, ?, ?)",
            [
                alert.alert_id,
                alert.severity,
                alert.source,
                alert.title,
                json.dumps(alert.details, default=str),
            ],
            self.settings,
        )

    def _post_webhook(self, alert: Alert) -> None:
        resp = requests.post(
            self.settings.alert_webhook_url, json={"text": alert.as_text()}, timeout=10
        )
        resp.raise_for_status()

    def send(self, alert: Alert) -> None:
        """Record and deliver an alert. Errors are logged, never raised."""
        log.warning("ALERT %s %s", alert.as_text(), alert.details)
        try:
            self._write_table(alert)
        except Exception:  # noqa: BLE001 - alerting must not mask the original failure
            log.exception("could not write alert %s to ops.alerts", alert.alert_id)
        if self.settings.alert_webhook_url:
            try:
                self._post_webhook(alert)
            except Exception:  # noqa: BLE001
                log.exception("could not post alert %s to webhook", alert.alert_id)


def airflow_failure_callback(context: dict[str, Any]) -> None:
    """Airflow ``on_failure_callback``: alert when a task fails.

    Data quality failures already raised their own, more specific alert, so they are
    skipped here to avoid paging twice for one problem.
    """
    exc = context.get("exception")
    if isinstance(exc, DataQualityError):
        return
    ti = context.get("ti") or context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown")
    task_id = getattr(ti, "task_id", "unknown")
    AlertSink().send(
        Alert(
            severity="critical",
            source=f"airflow:{dag_id}.{task_id}",
            title=f"task failed: {type(exc).__name__ if exc else 'unknown error'}",
            details={
                "run_id": getattr(ti, "run_id", None),
                "try_number": getattr(ti, "try_number", None),
                "error": str(exc)[:2000] if exc else None,
            },
        )
    )
