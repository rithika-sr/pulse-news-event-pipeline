"""Session-based event simulation.

Events are generated a session at a time, which gives realistic funnels and timing:
a session is a run of impressions; some impressions lead to a click, some clicks to a
read (with dwell time), and a few reads to a share. Events inside a session are a few
seconds apart, so the downstream 30-minute-gap sessionization has real structure to find.
"""

from __future__ import annotations

import math
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from pulse.generator.catalog import NATIONAL, Article, User

EVENT_TYPES: tuple[str, ...] = ("impression", "click", "read", "share")
APP_VERSIONS: tuple[str, ...] = ("5.12.0", "5.13.1", "5.14.0")


@dataclass(frozen=True)
class GeneratorParams:
    """Knobs for the session simulator (see ``defaults.yaml``)."""

    impressions_per_session_mean: float = 8
    base_ctr: float = 0.08
    read_given_click: float = 0.70
    share_given_read: float = 0.05
    read_seconds_median: float = 45
    seconds_between_events_mean: float = 12
    duplicate_rate: float = 0.005
    referrers: tuple[tuple[str, float], ...] = (
        ("feed", 0.70),
        ("push", 0.15),
        ("search", 0.10),
        ("share_link", 0.05),
    )

    @classmethod
    def from_config(cls, cfg: dict[str, Any]) -> GeneratorParams:
        """Build params from the ``generator`` section of the pipeline config."""
        return cls(
            impressions_per_session_mean=cfg["impressions_per_session_mean"],
            base_ctr=cfg["base_ctr"],
            read_given_click=cfg["read_given_click"],
            share_given_read=cfg["share_given_read"],
            read_seconds_median=cfg["read_seconds_median"],
            seconds_between_events_mean=cfg["seconds_between_events_mean"],
            duplicate_rate=cfg["duplicate_rate"],
            referrers=tuple(cfg["referrers"].items()),
        )

    @property
    def events_per_session(self) -> float:
        """Expected events per session, used to turn an events/day target into sessions."""
        p_click = self.base_ctr
        per_impression = 1 + p_click * (1 + self.read_given_click * (1 + self.share_given_read))
        return self.impressions_per_session_mean * per_impression


def format_ts(ts: datetime) -> str:
    """ISO-8601 UTC with millisecond precision, the wire format for ``event_ts``."""
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


class EventSimulator:
    """Generates engagement events for a fixed user and article catalog.

    The simulator is fully determined by its ``seed``: the same seed and time window
    always produce the same events, which makes replays and backfills reproducible.
    """

    def __init__(
        self,
        users: list[User],
        articles: list[Article],
        params: GeneratorParams,
        seed: int,
    ) -> None:
        self.users = users
        self.articles = articles
        self.params = params
        self.rng = random.Random(seed)
        self._user_weights = [u.activity_weight for u in users]
        # Articles indexed by (city, category) so a session can favour local, preferred content.
        self._by_category: dict[str, list[Article]] = {}
        for a in articles:
            self._by_category.setdefault(a.category, []).append(a)
        self._category_weights = {
            c: [a.popularity_weight for a in arts] for c, arts in self._by_category.items()
        }
        self._referrer_names = [r for r, _ in params.referrers]
        self._referrer_weights = [w for _, w in params.referrers]

    # ------------------------------------------------------------------ helpers
    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _pick_article(self, user: User) -> Article:
        cats = list(user.category_prefs)
        category = self.rng.choices(cats, weights=[user.category_prefs[c] for c in cats])[0]
        pool = self._by_category[category]
        weights = self._category_weights[category]
        # Up to 5 draws to find something local or national; otherwise take what we got.
        article = pool[0]
        for _ in range(5):
            article = self.rng.choices(pool, weights=weights)[0]
            if article.city in (user.home_city, NATIONAL):
                break
        return article

    def _gap(self) -> timedelta:
        return timedelta(seconds=self.rng.expovariate(1 / self.params.seconds_between_events_mean))

    def _event(
        self,
        event_type: str,
        user: User,
        article: Article,
        ts: datetime,
        referrer: str,
        app_version: str,
        read_seconds: int | None = None,
    ) -> dict[str, Any]:
        return {
            "event_id": self._uuid(),
            "event_type": event_type,
            "user_id": user.user_id,
            "article_id": article.article_id,
            "event_ts": format_ts(ts),
            "platform": user.platform,
            "city": user.home_city,
            "referrer": referrer,
            "app_version": app_version,
            "read_seconds": read_seconds,
        }

    # ------------------------------------------------------------------ public
    def session(self, start: datetime) -> list[dict[str, Any]]:
        """Simulate one session starting at ``start`` and return its events in time order."""
        p = self.params
        user = self.rng.choices(self.users, weights=self._user_weights)[0]
        referrer = self.rng.choices(self._referrer_names, weights=self._referrer_weights)[0]
        app_version = self.rng.choice(APP_VERSIONS)
        n_impressions = max(1, int(self.rng.expovariate(1 / p.impressions_per_session_mean)) + 1)
        ts = start
        events: list[dict[str, Any]] = []
        for _ in range(n_impressions):
            article = self._pick_article(user)
            events.append(self._event("impression", user, article, ts, referrer, app_version))
            # Users click more on categories they prefer (affinity lifts CTR up to ~3x).
            ctr = min(0.9, p.base_ctr * (0.5 + 2.5 * user.category_prefs[article.category]))
            if self.rng.random() < ctr:
                ts += self._gap()
                events.append(self._event("click", user, article, ts, referrer, app_version))
                if self.rng.random() < p.read_given_click:
                    dwell = int(self.rng.lognormvariate(math.log(p.read_seconds_median), 0.8))
                    dwell = max(3, min(dwell, 1800))
                    ts += timedelta(seconds=dwell)
                    events.append(
                        self._event("read", user, article, ts, referrer, app_version, dwell)
                    )
                    if self.rng.random() < p.share_given_read:
                        ts += self._gap()
                        events.append(
                            self._event("share", user, article, ts, referrer, app_version)
                        )
            ts += self._gap()
        return events

    def window(
        self,
        start: datetime,
        end: datetime,
        n_sessions: int,
    ) -> list[dict[str, Any]]:
        """Simulate ``n_sessions`` sessions starting uniformly in ``[start, end)``.

        Producer retries are simulated by re-emitting a small share of events with the
        same ``event_id`` (at-least-once delivery), which the DWD layer must dedupe.
        """
        span = (end - start).total_seconds()
        events: list[dict[str, Any]] = []
        for _ in range(n_sessions):
            offset = timedelta(seconds=self.rng.random() * span)
            events.extend(self.session(start + offset))
        dupes = [dict(e) for e in events if self.rng.random() < self.params.duplicate_rate]
        events.extend(dupes)
        events.sort(key=lambda e: e["event_ts"])
        return events

    def replay_day(
        self,
        day: datetime,
        events_per_day: int,
        hourly_weights: list[float],
    ) -> Iterator[dict[str, Any]]:
        """Yield one simulated day of events, hour by hour, following the diurnal curve."""
        sessions_per_day = events_per_day / self.params.events_per_session
        total_w = sum(hourly_weights)
        for hour, w in enumerate(hourly_weights):
            h_start = day.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(hours=hour)
            n = round(sessions_per_day * w / total_w)
            yield from self.window(h_start, h_start + timedelta(hours=1), n)


def inject_faults(
    events: list[dict[str, Any]],
    rng: random.Random,
    null_user_rate: float = 0.0,
    bad_type_rate: float = 0.0,
) -> list[dict[str, Any]]:
    """Corrupt a share of events to exercise the quality checks.

    ``null_user_rate`` drops ``user_id``; ``bad_type_rate`` writes an event type the
    contract does not allow. Both should end up in the DWD quarantine table.
    """
    out = []
    for e in events:
        e = dict(e)
        if rng.random() < null_user_rate:
            e["user_id"] = None
        if rng.random() < bad_type_rate:
            e["event_type"] = "view"
        out.append(e)
    return out
