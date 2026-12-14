import json
from datetime import UTC, datetime

import pytest

from pulse.schemas import ODS_COLUMNS
from pulse.streaming.ods_stream import parse_events

pytestmark = pytest.mark.spark


def kafka_rows(spark, payloads):
    rows = [
        (p.encode() if isinstance(p, str) else json.dumps(p).encode(), 0, i, datetime.now(UTC))
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(
        rows, "value binary, partition int, offset long, timestamp timestamp"
    )


def test_parse_valid_event(spark, fixture_events):
    out = parse_events(kafka_rows(spark, fixture_events[:5])).collect()
    assert len(out) == 5
    assert tuple(out[0].asDict().keys()) == ODS_COLUMNS
    first = out[0]
    assert first.event_id == fixture_events[0]["event_id"]
    assert first.event_ts == datetime.fromisoformat(fixture_events[0]["event_ts"]).replace(
        tzinfo=None
    )
    assert first.raw_payload is None
    assert first.kafka_offset == 0


def test_malformed_message_is_kept_with_payload(spark):
    out = parse_events(kafka_rows(spark, ["not json at all"])).collect()[0]
    assert out.event_id is None
    assert out.raw_payload == "not json at all"


def test_read_seconds_typed(spark, fixture_events):
    reads = [e for e in fixture_events if e["event_type"] == "read"][:3]
    out = parse_events(kafka_rows(spark, reads)).collect()
    assert all(isinstance(r.read_seconds, int) and r.read_seconds > 0 for r in out)
