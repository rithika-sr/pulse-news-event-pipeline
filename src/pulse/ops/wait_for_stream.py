"""Block until ODS holds every message currently in the Kafka topic.

Compares the sum of Kafka high watermarks with the ODS row count (via Trino), which is
also a quick end-to-end lag check: the two numbers should converge within a few triggers.
"""

from __future__ import annotations

import argparse
import logging
import time

from confluent_kafka import Consumer, TopicPartition

from pulse.config import get_settings
from pulse.trino_client import query

log = logging.getLogger("pulse.ops.wait_for_stream")


def kafka_total_messages(bootstrap: str, topic: str) -> int:
    """Sum of (high - low) watermarks across all partitions of ``topic``."""
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "pulse-lag-probe"})
    try:
        meta = consumer.list_topics(topic, timeout=10).topics[topic]
        total = 0
        for p in meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            total += high - low
        return total
    finally:
        consumer.close()


def ods_rows() -> int:
    """Current row count of ODS (0 if the table does not exist yet)."""
    try:
        return int(query("SELECT count(*) FROM lake.ods.user_events")[0][0])
    except Exception:  # noqa: BLE001 - table may not exist before the first batch
        return 0


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--timeout", type=int, default=900)
    a = p.parse_args()
    s = get_settings()
    target = kafka_total_messages(s.kafka_bootstrap, s.kafka_topic)
    t0 = time.time()
    while True:
        n = ods_rows()
        log.info("ods rows %d / kafka messages %d", n, target)
        if n >= target:
            log.info("stream caught up in %.0fs", time.time() - t0)
            return
        if time.time() - t0 > a.timeout:
            raise TimeoutError(f"ODS has {n} of {target} rows after {a.timeout}s")
        time.sleep(10)


if __name__ == "__main__":
    main()
