"""CLI for the synthetic event generator.

Examples::

    python -m pulse.generator replay --start 2026-12-10 --days 3
    python -m pulse.generator live --eps 50 --duration 600
    python -m pulse.generator live --eps 50 --duration 120 --null-user-rate 0.08
    python -m pulse.generator fixture --out tests/fixtures/events_sample.jsonl
"""

from __future__ import annotations

import argparse
import heapq
import itertools
import json
import logging
import random
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pulse.config import get_settings, load_pipeline_config
from pulse.generator.catalog import build_articles, build_users
from pulse.generator.events import EventSimulator, GeneratorParams, format_ts, inject_faults

log = logging.getLogger("pulse.generator")


def _simulator(seed_offset: int = 0, n_users: int | None = None, n_articles: int | None = None):
    cfg = load_pipeline_config()["generator"]
    users = build_users(n_users or cfg["n_users"], cfg["categories"], cfg["platforms"], cfg["seed"])
    articles = build_articles(n_articles or cfg["n_articles"], cfg["categories"], cfg["seed"])
    params = GeneratorParams.from_config(cfg)
    return cfg, EventSimulator(users, articles, params, seed=cfg["seed"] + seed_offset)


def cmd_replay(args: argparse.Namespace) -> None:
    """Replay whole historical days into Kafka as fast as the broker accepts them."""
    from pulse.generator.producer import EventProducer

    settings = get_settings()
    producer = EventProducer(settings.kafka_bootstrap, settings.kafka_topic)
    start = datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=UTC)
    total, t0 = 0, time.perf_counter()
    for d in range(args.days):
        day = start + timedelta(days=d)
        # Seed per day so replaying the same day always yields identical events.
        cfg, sim = _simulator(seed_offset=int(day.strftime("%Y%m%d")))
        n = producer.send_many(
            sim.replay_day(day, args.events_per_day or cfg["events_per_day"], cfg["hourly_weights"])
        )
        total += n
        log.info("replayed %s: %d events", day.date(), n)
    producer.flush()
    elapsed = time.perf_counter() - t0
    log.info(
        "replay done: %d events in %.1fs (%.0f events/s), %d delivery errors",
        total,
        elapsed,
        total / elapsed,
        producer.errors,
    )


def cmd_live(args: argparse.Namespace) -> None:
    """Emit events in real time at roughly ``--eps`` events per second."""
    from pulse.generator.producer import EventProducer

    settings = get_settings()
    producer = EventProducer(settings.kafka_bootstrap, settings.kafka_topic)
    cfg, sim = _simulator(seed_offset=int(time.time()))
    rng = random.Random(cfg["seed"])
    sessions_per_sec = args.eps / sim.params.events_per_session
    pending: list[tuple[str, int, dict]] = []
    counter = itertools.count()
    sent, t_end = 0, time.time() + args.duration
    while time.time() < t_end:
        now = datetime.now(UTC)
        n = int(sessions_per_sec) + (1 if rng.random() < sessions_per_sec % 1 else 0)
        batch = sim.window(now, now + timedelta(seconds=1), n)
        batch = inject_faults(batch, rng, args.null_user_rate, args.bad_type_rate)
        for e in batch:
            heapq.heappush(pending, (e["event_ts"], next(counter), e))
        now_s = format_ts(datetime.now(UTC))
        while pending and pending[0][0] <= now_s:
            _, _, e = heapq.heappop(pending)
            if rng.random() < args.late_rate:
                # Late arrival: the event happened minutes ago but is only delivered now.
                lag = timedelta(minutes=rng.uniform(1, cfg["max_late_minutes"]))
                e["event_ts"] = format_ts(datetime.now(UTC) - lag)
            producer.send(e)
            sent += 1
        time.sleep(max(0.0, 1.0 - (time.time() % 1.0)))
    producer.flush()
    log.info("live done: %d events sent, %d delivery errors", sent, producer.errors)


def cmd_fixture(args: argparse.Namespace) -> None:
    """Write a small JSONL sample for tests (synthetic, includes dupes and bad rows)."""
    _, sim = _simulator(n_users=200, n_articles=100)
    rng = random.Random(7)
    day = datetime(2026, 12, 10, tzinfo=UTC)
    events = []
    for hour in (7, 8, 19, 23):
        start = day + timedelta(hours=hour)
        events.extend(sim.window(start, start + timedelta(hours=1), 12))
    events = inject_faults(events, rng, null_user_rate=0.01, bad_type_rate=0.01)
    # Guarantee a few producer-retry duplicates so dedupe is always exercised.
    events.extend(dict(e) for e in events[10:15])
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
    log.info("wrote %d events to %s", len(events), out)


def main() -> None:
    """Parse arguments and dispatch to a subcommand."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(prog="pulse.generator", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("replay", help="replay historical days into Kafka")
    p.add_argument("--start", required=True, help="first day, YYYY-MM-DD (UTC)")
    p.add_argument("--days", type=int, default=1)
    p.add_argument("--events-per-day", type=int, default=None)
    p.set_defaults(func=cmd_replay)

    p = sub.add_parser("live", help="stream events in real time")
    p.add_argument("--eps", type=float, default=50.0, help="target events per second")
    p.add_argument("--duration", type=int, default=600, help="seconds to run")
    p.add_argument("--late-rate", type=float, default=0.01)
    p.add_argument("--null-user-rate", type=float, default=0.0)
    p.add_argument("--bad-type-rate", type=float, default=0.0)
    p.set_defaults(func=cmd_live)

    p = sub.add_parser("fixture", help="write a small JSONL fixture for tests")
    p.add_argument("--out", default="tests/fixtures/events_sample.jsonl")
    p.set_defaults(func=cmd_fixture)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
