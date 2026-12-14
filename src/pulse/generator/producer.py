"""Kafka producer wrapper for the event generator."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from typing import Any

from confluent_kafka import Producer

log = logging.getLogger(__name__)


class EventProducer:
    """Publishes events as JSON to Kafka, keyed by ``user_id``.

    Keying by user keeps each user's events in one partition and therefore in order,
    which matters for sessionization downstream.
    """

    def __init__(self, bootstrap: str, topic: str) -> None:
        self.topic = topic
        self.errors = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "linger.ms": 50,
                "batch.num.messages": 10000,
                "compression.type": "lz4",
                "acks": "all",
                "enable.idempotence": True,
            }
        )

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.errors += 1
            log.error("delivery failed: %s", err)

    def send(self, event: dict[str, Any]) -> None:
        """Queue one event; blocks briefly if the local queue is full."""
        payload = json.dumps(event, separators=(",", ":")).encode()
        key = (event.get("user_id") or "unknown").encode()
        while True:
            try:
                self._producer.produce(self.topic, payload, key, on_delivery=self._on_delivery)
                break
            except BufferError:
                self._producer.poll(0.5)
        self._producer.poll(0)

    def send_many(self, events: Iterable[dict[str, Any]]) -> int:
        """Queue many events and return how many were queued."""
        n = 0
        for e in events:
            self.send(e)
            n += 1
        return n

    def flush(self, timeout: float = 60.0) -> None:
        """Wait for all queued events to be acknowledged."""
        remaining = self._producer.flush(timeout)
        if remaining:
            log.warning("%d events still undelivered after flush", remaining)
