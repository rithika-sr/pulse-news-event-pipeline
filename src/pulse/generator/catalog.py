"""Deterministic user and article catalogs (the dimension seed).

The generator and the ``seed_dims`` job both build the catalog from the same seed, so
every ``user_id`` and ``article_id`` in the event stream has a matching dimension row.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from faker import Faker

# A fixed set of mid-size US metros keeps "local" meaningful without real user data.
CITIES: tuple[str, ...] = (
    "Austin",
    "Columbus",
    "Raleigh",
    "Sacramento",
    "Tucson",
    "Omaha",
    "Boise",
    "Richmond",
    "Madison",
    "Spokane",
    "Albany",
    "Fresno",
)
NATIONAL = "national"


@dataclass(frozen=True)
class User:
    """A simulated app user."""

    user_id: str
    home_city: str
    platform: str
    signup_date: date
    activity_weight: float
    category_prefs: dict[str, float]


@dataclass(frozen=True)
class Article:
    """A simulated news article."""

    article_id: str
    title: str
    category: str
    city: str
    publish_ts: datetime
    popularity_weight: float


def _weighted_choice(rng: random.Random, weights: dict[str, float]) -> str:
    keys = list(weights)
    return rng.choices(keys, weights=[weights[k] for k in keys], k=1)[0]


def build_users(
    n_users: int,
    categories: list[str],
    platforms: dict[str, float],
    seed: int,
    as_of: date = date(2026, 12, 1),
) -> list[User]:
    """Build ``n_users`` users with skewed activity and per-user category preferences.

    Activity follows a lognormal so a small share of users produce most events, which is
    what real engagement data looks like and what makes per-user features interesting.
    """
    rng = random.Random(seed)
    users: list[User] = []
    for i in range(n_users):
        # Dirichlet via normalised gammas: each user prefers a few categories.
        raw = {c: rng.gammavariate(0.6, 1.0) for c in categories}
        total = sum(raw.values())
        users.append(
            User(
                user_id=f"u{i:06d}",
                home_city=rng.choice(CITIES),
                platform=_weighted_choice(rng, platforms),
                signup_date=as_of - timedelta(days=rng.randint(0, 900)),
                activity_weight=rng.lognormvariate(0.0, 1.0),
                category_prefs={c: v / total for c, v in raw.items()},
            )
        )
    return users


def build_articles(
    n_articles: int,
    categories: list[str],
    seed: int,
    as_of: datetime = datetime(2026, 12, 1, tzinfo=UTC),
) -> list[Article]:
    """Build ``n_articles`` articles with Zipf-like popularity.

    About 20% of articles are national; the rest belong to one of the local cities.
    Titles come from Faker so the dimension looks plausible in ad hoc queries.
    """
    rng = random.Random(seed + 1)
    fake = Faker()
    fake.seed_instance(seed + 1)
    articles: list[Article] = []
    for i in range(n_articles):
        city = NATIONAL if rng.random() < 0.2 else rng.choice(CITIES)
        articles.append(
            Article(
                article_id=f"a{i:05d}",
                title=fake.sentence(nb_words=8).rstrip("."),
                category=rng.choice(categories),
                city=city,
                publish_ts=as_of + timedelta(minutes=rng.randint(-14 * 24 * 60, 30 * 24 * 60)),
                popularity_weight=1.0 / (i % 500 + 1) ** 0.8,
            )
        )
    return articles
