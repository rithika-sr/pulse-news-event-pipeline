from datetime import date

import pytest

from pulse.transforms.dwd import build_fct_user_event
from pulse.transforms.dws import article_engagement_daily, user_features_daily
from tests.helpers import ODS_DDL, ods_row

pytestmark = pytest.mark.spark

DIM_ARTICLE = [("a1", "t1", "news", "Austin", None), ("a2", "t2", "sports", "national", None)]


def dims(spark):
    return spark.createDataFrame(
        DIM_ARTICLE,
        "article_id string, title string, category string, city string, publish_ts timestamp",
    )


def fct_from(spark, rows):
    fct, _ = build_fct_user_event(spark.createDataFrame(rows, ODS_DDL), 30)
    return fct


def test_article_engagement_counts_and_rates(spark):
    rows = [
        ods_row("1", "impression", "u1", "2026-12-10 08:00:00"),
        ods_row("2", "impression", "u2", "2026-12-10 08:00:00"),
        ods_row("3", "impression", "u3", "2026-12-10 08:00:00"),
        ods_row("4", "impression", "u4", "2026-12-10 08:00:00"),
        ods_row("5", "click", "u1", "2026-12-10 08:00:10"),
        ods_row("6", "read", "u1", "2026-12-10 08:01:00", read_seconds=40),
        ods_row("7", "click", "u2", "2026-12-10 08:00:10"),
        ods_row("8", "share", "u1", "2026-12-10 08:02:00"),
        ods_row("9", "impression", "u1", "2026-12-10 08:00:00", article_id="a2"),
    ]
    out = {
        r.article_id: r
        for r in article_engagement_daily(fct_from(spark, rows), dims(spark)).collect()
    }
    a1 = out["a1"]
    assert (a1.impressions, a1.clicks, a1.reads, a1.shares, a1.unique_users) == (4, 2, 1, 1, 4)
    assert a1.ctr == pytest.approx(0.5)
    assert a1.read_rate == pytest.approx(0.5)
    assert a1.avg_read_seconds == pytest.approx(40)
    assert a1.category == "news" and a1.article_city == "Austin"
    a2 = out["a2"]
    assert a2.clicks == 0 and a2.read_rate is None and a2.avg_read_seconds is None


def test_user_features_windows(spark):
    rows = [
        # 2026-12-01: outside the 7d window for 12-10, inside 28d
        ods_row("1", "impression", "u1", "2026-12-01 08:00:00", article_id="a2"),
        ods_row("2", "click", "u1", "2026-12-01 08:00:05", article_id="a2"),
        ods_row("3", "share", "u1", "2026-12-01 08:00:10", article_id="a2"),
        # 2026-12-08: inside 7d
        ods_row("4", "impression", "u1", "2026-12-08 08:00:00"),
        ods_row("5", "click", "u1", "2026-12-08 08:00:30"),
        ods_row("6", "read", "u1", "2026-12-08 08:02:00", read_seconds=90),
        # 2026-12-10: feature date itself, two sessions
        ods_row("7", "impression", "u1", "2026-12-10 08:00:00"),
        ods_row("8", "impression", "u1", "2026-12-10 08:10:00"),
        ods_row("9", "impression", "u1", "2026-12-10 12:00:00"),
        ods_row("10", "click", "u1", "2026-12-10 12:00:30"),
    ]
    feats = user_features_daily(
        fct_from(spark, rows), dims(spark), date(2026, 12, 10), date(2026, 12, 11), 28
    ).collect()
    assert len(feats) == 1
    f = feats[0]
    assert f.events_1d == 4
    assert (f.impressions_7d, f.clicks_7d, f.reads_7d) == (4, 2, 1)
    assert f.shares_28d == 1
    assert f.ctr_7d == pytest.approx(0.5)
    assert f.read_seconds_7d == 90
    # 12-08: one session of 120s; 12-10: sessions of 600s and 30s
    assert f.sessions_7d == 3
    assert f.avg_session_minutes_7d == pytest.approx((120 + 600 + 30) / 3 / 60)
    assert (f.active_days_7d, f.active_days_28d, f.days_since_last_active) == (2, 3, 0)
    # clicks over 28d: news (a1) x2, sports (a2) x1
    assert f.top_category_28d == "news"
    assert f.category_affinity_28d == {
        "news": pytest.approx(0.6667),
        "sports": pytest.approx(0.3333),
    }


def test_user_features_only_for_requested_range_and_recent_users(spark):
    rows = [
        ods_row("1", "impression", "u1", "2026-11-01 08:00:00"),  # too old for 12-10
        ods_row("2", "impression", "u2", "2026-12-09 08:00:00"),
    ]
    feats = user_features_daily(
        fct_from(spark, rows), dims(spark), date(2026, 12, 10), date(2026, 12, 12), 28
    ).collect()
    got = sorted(
        (str(f.feature_date), f.user_id, f.days_since_last_active, f.events_1d) for f in feats
    )
    assert got == [("2026-12-10", "u2", 1, 0), ("2026-12-11", "u2", 2, 0)]
    assert all(f.top_category_28d is None for f in feats)
