"""Freshness monitor, run through Trino so it stays cheap enough to run every few minutes.

Two signals:

* ``event_freshness_minutes``: now minus the newest ``event_ts`` in ODS. Answers "how old
  is the newest data an analyst can query?" and is the SLA.
* ``ingest_staleness_minutes``: now minus the newest ``ingest_ts``. If this grows while
  Kafka still has traffic, the streaming job has stopped.

The p95 end-to-end latency (``ingest_ts - event_ts``) over the last 15 minutes is
recorded too, for trend tracking.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass

from pulse.alerting import Alert, AlertSink, DataQualityError
from pulse.config import Settings, get_settings, load_pipeline_config
from pulse.quality.checks import FAIL, PASS, WARN, CheckResult
from pulse.trino_client import query

log = logging.getLogger(__name__)

FRESHNESS_SQL = """
SELECT
    date_diff('millisecond', max(event_ts), current_timestamp) / 60000.0,
    date_diff('millisecond', max(ingest_ts), current_timestamp) / 60000.0,
    approx_percentile(
        date_diff('millisecond', event_ts, ingest_ts) / 1000.0, 0.95
    ) FILTER (WHERE ingest_ts > current_timestamp - INTERVAL '15' MINUTE),
    count_if(ingest_ts > current_timestamp - INTERVAL '15' MINUTE)
FROM lake.ods.user_events
WHERE event_ts > current_timestamp - INTERVAL '1' DAY
"""


@dataclass(frozen=True)
class FreshnessSnapshot:
    """Raw freshness numbers (minutes / seconds); ``None`` when ODS has no recent data."""

    event_freshness_min: float | None
    ingest_staleness_min: float | None
    p95_latency_s: float | None
    rows_last_15m: int


def evaluate(snap: FreshnessSnapshot, sla_minutes: float) -> list[CheckResult]:
    """Turn a snapshot into check results. Pure function, unit-tested."""
    t, part = "ods.user_events", "last_24h"

    def grade(name: str, value: float | None) -> CheckResult:
        if value is None:
            return CheckResult(t, part, name, FAIL, -1, sla_minutes, "no events in the last 24h")
        status = PASS if value <= sla_minutes else FAIL
        return CheckResult(t, part, name, status, round(value, 2), sla_minutes, f"{value:.1f} min")

    results = [
        grade("event_freshness_minutes", snap.event_freshness_min),
        grade("ingest_staleness_minutes", snap.ingest_staleness_min),
    ]
    p95 = snap.p95_latency_s
    results.append(
        CheckResult(
            t,
            "last_15m",
            "p95_end_to_end_latency_seconds",
            PASS if p95 is not None and p95 <= sla_minutes * 60 else WARN,
            round(p95, 2) if p95 is not None else -1,
            sla_minutes * 60,
            f"{snap.rows_last_15m} rows ingested in the last 15 min",
        )
    )
    return results


def take_snapshot(settings: Settings | None = None) -> FreshnessSnapshot:
    """Query ODS through Trino."""
    row = query(FRESHNESS_SQL, settings=settings)[0]
    return FreshnessSnapshot(
        event_freshness_min=float(row[0]) if row[0] is not None else None,
        ingest_staleness_min=float(row[1]) if row[1] is not None else None,
        p95_latency_s=float(row[2]) if row[2] is not None else None,
        rows_last_15m=int(row[3] or 0),
    )


def _record(results: list[CheckResult], settings: Settings) -> str:
    run_id = str(uuid.uuid4())
    values = ", ".join(["(?, current_timestamp, ?, ?, ?, ?, ?, ?, ?)"] * len(results))
    params: list = []
    for r in results:
        params += [
            run_id,
            r.table_name,
            r.partition_key,
            r.check_name,
            r.status,
            float(r.observed),
            float(r.threshold),
            r.message,
        ]
    query(f"INSERT INTO lake.ops.dq_results VALUES {values}", params, settings)
    return run_id


def check_freshness(settings: Settings | None = None, sink: AlertSink | None = None) -> None:
    """Run the monitor: record results, alert, raise :class:`DataQualityError` on SLA breach."""
    s = settings or get_settings()
    sla = load_pipeline_config()["quality"]["freshness_sla_minutes"]
    results = evaluate(take_snapshot(s), sla)
    run_id = _record(results, s)
    for r in results:
        log.info("freshness %-5s %s: %s", r.status, r.check_name, r.message)
    failed = [r for r in results if r.status == FAIL]
    if failed:
        (sink or AlertSink(s)).send(
            Alert(
                severity="critical",
                source="freshness:ods.user_events",
                title=f"freshness SLA ({sla} min) breached",
                details={"run_id": run_id, "checks": [r.as_row() for r in failed]},
            )
        )
        raise DataQualityError(f"freshness SLA breached (run_id={run_id})")


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    check_freshness()


if __name__ == "__main__":
    main()
