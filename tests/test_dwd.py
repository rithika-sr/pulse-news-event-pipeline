from datetime import date

import pytest

from pulse.transforms.dwd import FCT_COLUMNS, build_fct_user_event, dedupe, split_valid
from tests.helpers import ODS_DDL, ods_row

pytestmark = pytest.mark.spark


def ods(spark, rows):
    return spark.createDataFrame(rows, ODS_DDL)


def test_split_valid_tags_each_rule(spark):
    rows = [
        ods_row("e1", "click", "u1", "2026-12-10 08:00:00"),
        ods_row(None, "click", "u1", "2026-12-10 08:00:00", raw_payload="{bad"),
        ods_row("e3", "click", None, "2026-12-10 08:00:00"),
        ods_row("e4", "view", "u1", "2026-12-10 08:00:00"),
        ods_row("e5", "read", "u1", "2026-12-10 08:00:00", read_seconds=None),
        ods_row("e6", "click", "u1", None),
        ods_row("e7", "click", "u1", "2026-12-10 08:00:00", article_id=None),
    ]
    valid, rejected = split_valid(ods(spark, rows))
    assert [r.event_id for r in valid.collect()] == ["e1"]
    reasons = {r.event_id: r.reject_reason for r in rejected.collect()}
    assert reasons == {
        None: "unparseable_or_missing_event_id",
        "e3": "missing_user_id",
        "e4": "invalid_event_type",
        "e5": "invalid_read_seconds",
        "e6": "missing_event_ts",
        "e7": "missing_article_id",
    }


def test_dedupe_keeps_first_ingested_copy(spark):
    rows = [
        ods_row(
            "e1", "click", "u1", "2026-12-10 08:00:00", offset=5, ingest_ts="2026-12-10 08:01:00"
        ),
        ods_row(
            "e1", "click", "u1", "2026-12-10 08:00:00", offset=9, ingest_ts="2026-12-10 08:02:00"
        ),
        ods_row("e2", "click", "u1", "2026-12-10 08:00:05"),
    ]
    out = dedupe(ods(spark, rows)).collect()
    assert sorted(r.event_id for r in out) == ["e1", "e2"]
    assert next(r for r in out if r.event_id == "e1").kafka_offset == 5


def test_sessionize_splits_on_gap_and_midnight(spark):
    rows = [
        # session A: three events within 30 minutes of each other
        ods_row("a1", "impression", "u1", "2026-12-10 08:00:00"),
        ods_row("a2", "click", "u1", "2026-12-10 08:20:00"),
        ods_row("a3", "impression", "u1", "2026-12-10 08:49:59"),
        # 31-minute gap -> session B
        ods_row("b1", "impression", "u1", "2026-12-10 09:21:00"),
        # 23:50 then 00:05 next day: only 15 minutes apart, but cut at midnight
        ods_row("c1", "impression", "u1", "2026-12-10 23:50:00"),
        ods_row("d1", "impression", "u1", "2026-12-11 00:05:00"),
        # different user at the same time -> own session
        ods_row("x1", "impression", "u2", "2026-12-10 08:00:00"),
    ]
    fct, rejected = build_fct_user_event(ods(spark, rows), gap_minutes=30)
    assert rejected.count() == 0
    assert tuple(fct.columns) == FCT_COLUMNS
    s = {r.event_id: (r.session_id, r.session_seq, r.event_date) for r in fct.collect()}
    assert s["a1"][0] == s["a2"][0] == s["a3"][0]
    assert [s[k][1] for k in ("a1", "a2", "a3")] == [1, 2, 3]
    assert s["b1"][0] != s["a1"][0]
    assert s["c1"][0] != s["d1"][0]
    assert s["d1"][2] == date(2026, 12, 11)
    assert s["x1"][0] != s["a1"][0]
    assert len(s["a1"][0]) == 32


def test_session_ids_are_stable_across_runs(spark):
    rows = [
        ods_row("a1", "impression", "u1", "2026-12-10 08:00:00"),
        ods_row("a2", "click", "u1", "2026-12-10 08:00:10"),
    ]
    first = {
        r.event_id: r.session_id for r in build_fct_user_event(ods(spark, rows), 30)[0].collect()
    }
    second = {
        r.event_id: r.session_id
        for r in build_fct_user_event(ods(spark, list(reversed(rows))), 30)[0].collect()
    }
    assert first == second


def test_fixture_end_to_end_counts(spark, fixture_events):
    from pulse.streaming.ods_stream import parse_events
    from tests.test_stream_parse import kafka_rows

    parsed = parse_events(kafka_rows(spark, fixture_events))
    fct, rejected = build_fct_user_event(parsed, 30)
    ids = [e["event_id"] for e in fixture_events]
    n_bad = sum(
        1
        for e in fixture_events
        if e["user_id"] is None or e["event_type"] not in ("impression", "click", "read", "share")
    )
    assert rejected.count() == n_bad
    assert fct.count() == len(set(ids)) - len(
        {e["event_id"] for e in fixture_events if e["user_id"] is None or e["event_type"] == "view"}
    )
    assert fct.groupBy("event_id").count().filter("count > 1").count() == 0
