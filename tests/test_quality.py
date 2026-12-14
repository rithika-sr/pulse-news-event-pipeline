from datetime import date

import pytest

from pulse.alerting import Alert, DataQualityError, airflow_failure_callback
from pulse.quality import checks as c
from pulse.quality.freshness import FreshnessSnapshot, evaluate


class RecordingSink:
    def __init__(self):
        self.alerts: list[Alert] = []

    def send(self, alert: Alert) -> None:
        self.alerts.append(alert)


# ---------------------------------------------------------------- pure checks
def test_ratio_at_most_grades_warn_and_fail():
    assert c.ratio_at_most("q", "t", "p", 5, 1000, 0.01, 0.05).status == c.PASS
    assert c.ratio_at_most("q", "t", "p", 20, 1000, 0.01, 0.05).status == c.WARN
    assert c.ratio_at_most("q", "t", "p", 80, 1000, 0.01, 0.05).status == c.FAIL
    assert c.ratio_at_most("q", "t", "p", 0, 0, 0.01, 0.05).status == c.PASS


def test_ratio_at_least_flags_incomplete_partition():
    assert c.ratio_at_least("comp", "t", "p", 96, 100, 0.95).status == c.PASS
    assert c.ratio_at_least("comp", "t", "p", 90, 100, 0.95).status == c.FAIL


def test_equal_counts_reconciliation():
    assert c.equal_counts("r", "t", "p", 100, 100).status == c.PASS
    r = c.equal_counts("r", "t", "p", 99, 100)
    assert r.status == c.FAIL and r.observed == 1
    assert c.equal_counts("r", "t", "p", 0, 0).status == c.PASS


# ---------------------------------------------------------------- freshness
def test_freshness_within_sla_passes():
    snap = FreshnessSnapshot(2.0, 0.5, 40.0, 1200)
    statuses = {r.check_name: r.status for r in evaluate(snap, 15)}
    assert set(statuses.values()) == {c.PASS}


def test_stalled_stream_fails_freshness():
    snap = FreshnessSnapshot(42.0, 41.0, None, 0)
    statuses = {r.check_name: r.status for r in evaluate(snap, 15)}
    assert statuses["event_freshness_minutes"] == c.FAIL
    assert statuses["ingest_staleness_minutes"] == c.FAIL
    assert statuses["p95_end_to_end_latency_seconds"] == c.WARN


def test_empty_ods_fails_freshness():
    statuses = {r.status for r in evaluate(FreshnessSnapshot(None, None, None, 0), 15)[:2]}
    assert statuses == {c.FAIL}


# ---------------------------------------------------------------- alerting
def test_failure_callback_alerts_on_task_error(monkeypatch):
    sink = RecordingSink()
    monkeypatch.setattr("pulse.alerting.AlertSink", lambda *a, **k: sink)

    class TI:
        dag_id, task_id, run_id, try_number = "pulse_daily", "build_dwd", "r1", 2

    airflow_failure_callback({"ti": TI(), "exception": RuntimeError("spark died")})
    assert len(sink.alerts) == 1
    a = sink.alerts[0]
    assert a.severity == "critical" and a.source == "airflow:pulse_daily.build_dwd"
    assert a.details["error"] == "spark died"


def test_failure_callback_skips_dq_errors(monkeypatch):
    sink = RecordingSink()
    monkeypatch.setattr("pulse.alerting.AlertSink", lambda *a, **k: sink)
    airflow_failure_callback({"ti": None, "exception": DataQualityError("x")})
    assert sink.alerts == []


def test_alert_sink_never_raises(monkeypatch):
    from pulse.alerting import AlertSink
    from pulse.config import Settings

    def boom(*_a, **_k):
        raise ConnectionError("trino down")

    monkeypatch.setattr("pulse.trino_client.query", boom)
    AlertSink(Settings()).send(Alert("warning", "test", "trino unreachable"))


# ---------------------------------------------------------------- spark-backed checks
@pytest.mark.spark
def test_dataframe_checks(spark):
    df = spark.createDataFrame(
        [("e1", "click", 0.1), ("e1", "view", 1.5), ("e3", None, None)],
        "event_id string, event_type string, ctr double",
    )
    assert c.min_rows(df, "t", "p", 3).status == c.PASS
    assert c.min_rows(df, "t", "p", 4).status == c.FAIL
    assert c.unique(df, "t", "p", ["event_id"]).observed == 1
    assert c.no_nulls(df, "t", "p", ["event_type"]).observed == 1
    assert c.accepted_values(df, "t", "p", "event_type", ["click"]).observed == 2
    assert c.value_between(df, "t", "p", "ctr", 0, 1).observed == 1


@pytest.mark.spark
def test_schema_check_detects_drift(spark):
    df = spark.createDataFrame([("a", 1)], "event_id string, n int")
    assert c.schema_matches(df.schema, "t", {"event_id": "string", "n": "int"}).status == c.PASS
    assert c.schema_matches(df.schema, "t", {"event_id": "string"}).status == c.WARN
    assert c.schema_matches(df.schema, "t", {"event_id": "string", "n": "bigint"}).status == c.FAIL
    assert c.schema_matches(df.schema, "t", {"missing": "string"}).status == c.FAIL


def test_days_between():
    from pulse.jobs.common import days_between

    assert days_between(date(2026, 12, 30), date(2027, 1, 2)) == [
        date(2026, 12, 30),
        date(2026, 12, 31),
        date(2027, 1, 1),
    ]
