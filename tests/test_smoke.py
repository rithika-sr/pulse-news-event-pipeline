"""End-to-end smoke test on the synthetic fixture with a local Iceberg catalog.

Runs the real jobs (seed dims -> ODS -> DWD -> DWS -> quality suites) against a Hadoop
catalog in a temp directory. It must run in its own pytest process (``make smoke``)
because it needs a SparkSession with the Iceberg runtime on the classpath.
"""

from __future__ import annotations

from datetime import date

import pytest
import yaml

pytestmark = pytest.mark.smoke

START, END = date(2026, 12, 10), date(2026, 12, 12)


class RecordingSink:
    def __init__(self):
        self.alerts = []

    def send(self, alert):
        self.alerts.append(alert)


@pytest.fixture(scope="module")
def lake(tmp_path_factory, fixture_events):
    import os

    from tests.conftest import _ensure_java

    _ensure_java()
    from pulse import config
    from pulse.config import Settings, load_pipeline_config

    root = tmp_path_factory.mktemp("lake")
    cfg = load_pipeline_config()
    # The fixture is a few hundred events, so lower the daily volume floor.
    cfg["quality"]["min_daily_events"] = 10
    cfg_path = root / "pulse.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))
    os.environ.update(
        {
            "PULSE_CONFIG": str(cfg_path),
            "CATALOG_TYPE": "hadoop",
            "LOCAL_WAREHOUSE": str(root / "warehouse"),
            "SPARK_MASTER": "local[2]",
            "SPARK_SHUFFLE_PARTITIONS": "2",
        }
    )
    config.load_pipeline_config.cache_clear()

    from pulse.jobs.seed_dims import seed_dims
    from pulse.spark import build_spark
    from pulse.streaming.ods_stream import parse_events
    from pulse.tables import create_all
    from tests.test_stream_parse import kafka_rows

    settings = Settings()
    spark = build_spark("pulse-smoke", settings)
    create_all(spark, "lake")
    seed_dims(spark, "lake", n_users=200, n_articles=100)
    parse_events(kafka_rows(spark, fixture_events)).writeTo("lake.ods.user_events").append()
    yield spark
    spark.stop()


def test_pipeline_end_to_end(lake, fixture_events):
    from pulse.jobs.build_dwd import build_dwd
    from pulse.jobs.build_dws import build_dws

    spark = lake
    dwd = build_dwd(spark, "lake", START, END)
    n_bad = sum(
        1
        for e in fixture_events
        if e["user_id"] is None or e["event_type"] not in ("impression", "click", "read", "share")
    )
    assert dwd["quarantine_rows"] == n_bad
    assert (
        dwd["fct_rows"]
        == spark.table("lake.dwd.fct_user_event").select("event_id").distinct().count()
    )

    dws = build_dws(spark, "lake", START, END)
    assert dws["article_engagement_rows"] > 0 and dws["user_feature_rows"] > 0


def test_rebuild_is_idempotent(lake):
    from pulse.jobs.build_dwd import build_dwd
    from pulse.jobs.build_dws import build_dws

    spark = lake

    def snapshot():
        fct = spark.table("lake.dwd.fct_user_event")
        feats = spark.table("lake.dws.user_features_daily")
        return (
            fct.count(),
            sorted(r.session_id for r in fct.select("session_id").distinct().collect()),
            feats.count(),
            feats.agg({"clicks_7d": "sum"}).first()[0],
        )

    before = snapshot()
    build_dwd(spark, "lake", START, END)
    build_dws(spark, "lake", START, END)
    assert snapshot() == before


def test_quality_suites_record_results(lake):
    from pulse.quality.checks import FAIL, WARN
    from pulse.quality.suites import dwd_suite, dws_suite, record_and_enforce

    spark = lake
    results = dwd_suite(spark, "lake", START) + dws_suite(spark, "lake", START)
    failed = [r for r in results if r.status == FAIL]
    assert failed == [], failed
    # The fixture carries ~2.5% malformed rows on purpose: above the warn threshold.
    assert any(r.check_name == "quarantine_rate" and r.status == WARN for r in results)

    sink = RecordingSink()
    record_and_enforce(spark, "lake", results, source="smoke", sink=sink)
    assert spark.table("lake.ops.dq_results").count() == len(results)
    assert len(sink.alerts) == 1 and sink.alerts[0].severity == "warning"


def test_failed_check_blocks(lake):
    from pulse.alerting import DataQualityError
    from pulse.quality.checks import CheckResult
    from pulse.quality.suites import record_and_enforce

    bad = [CheckResult("dwd.fct_user_event", "p", "unique(event_id)", "fail", 3, 0, "dupes")]
    sink = RecordingSink()
    with pytest.raises(DataQualityError):
        record_and_enforce(lake, "lake", bad, source="smoke", sink=sink)
    assert sink.alerts[0].severity == "critical"
