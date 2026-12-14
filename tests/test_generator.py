import random
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest

from pulse.config import load_pipeline_config
from pulse.generator.catalog import NATIONAL, build_articles, build_users
from pulse.generator.events import (
    EVENT_TYPES,
    EventSimulator,
    GeneratorParams,
    format_ts,
    inject_faults,
)

CFG = load_pipeline_config()["generator"]
DAY = datetime(2026, 12, 10, tzinfo=UTC)


@pytest.fixture(scope="module")
def catalog():
    users = build_users(500, CFG["categories"], CFG["platforms"], seed=1)
    articles = build_articles(300, CFG["categories"], seed=1)
    return users, articles


def make_sim(catalog, seed=3, **overrides):
    users, articles = catalog
    params = GeneratorParams(**{**GeneratorParams.from_config(CFG).__dict__, **overrides})
    return EventSimulator(users, articles, params, seed=seed)


def test_catalog_is_deterministic():
    a = build_users(50, CFG["categories"], CFG["platforms"], seed=9)
    b = build_users(50, CFG["categories"], CFG["platforms"], seed=9)
    assert a == b
    assert build_articles(20, CFG["categories"], seed=9) == build_articles(
        20, CFG["categories"], seed=9
    )


def test_category_prefs_sum_to_one(catalog):
    users, _ = catalog
    for u in users[:50]:
        assert sum(u.category_prefs.values()) == pytest.approx(1.0)


def test_articles_are_local_or_national(catalog):
    _, articles = catalog
    cities = Counter(a.city for a in articles)
    assert NATIONAL in cities and len(cities) > 2


def test_session_funnel_is_ordered_and_consistent(catalog):
    sim = make_sim(catalog)
    for _ in range(50):
        events = sim.session(DAY)
        assert events[0]["event_type"] == "impression"
        assert [e["event_ts"] for e in events] == sorted(e["event_ts"] for e in events)
        assert len({e["user_id"] for e in events}) == 1
        for e in events:
            assert e["event_type"] in EVENT_TYPES
            assert (e["read_seconds"] is not None) == (e["event_type"] == "read")


def test_same_seed_same_events(catalog):
    a = make_sim(catalog, seed=5).window(DAY, DAY + timedelta(hours=1), 20)
    b = make_sim(catalog, seed=5).window(DAY, DAY + timedelta(hours=1), 20)
    assert a == b


def test_duplicates_reuse_event_id(catalog):
    sim = make_sim(catalog, duplicate_rate=0.2)
    events = sim.window(DAY, DAY + timedelta(hours=1), 30)
    ids = Counter(e["event_id"] for e in events)
    assert any(c > 1 for c in ids.values())


def test_replay_day_volume_close_to_target(catalog):
    sim = make_sim(catalog)
    n = sum(1 for _ in sim.replay_day(DAY, 20000, CFG["hourly_weights"]))
    assert 0.8 * 20000 < n < 1.2 * 20000


def test_funnel_rates_roughly_match_params(catalog):
    sim = make_sim(catalog, duplicate_rate=0.0)
    events = sim.window(DAY, DAY + timedelta(hours=1), 2000)
    counts = Counter(e["event_type"] for e in events)
    ctr = counts["click"] / counts["impression"]
    assert 0.03 < ctr < 0.2
    assert 0.6 < counts["read"] / counts["click"] < 0.8


def test_inject_faults_marks_rows():
    rows = [{"user_id": "u1", "event_type": "click"} for _ in range(1000)]
    out = inject_faults(rows, random.Random(0), null_user_rate=0.1, bad_type_rate=0.1)
    assert 50 < sum(r["user_id"] is None for r in out) < 150
    assert 50 < sum(r["event_type"] == "view" for r in out) < 150
    assert all(r["user_id"] == "u1" for r in rows)  # input left untouched


def test_format_ts_is_utc_millis():
    assert format_ts(datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)) == (
        "2026-01-02T03:04:05.678Z"
    )
