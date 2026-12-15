"""Unit and live-broker tests for M3.7 Dead Letter Queue and retry handling."""

from __future__ import annotations

import json
import socket
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from src.streaming.config import KafkaConsumerConfig, KafkaProducerConfig
from src.streaming.consumer import BatchHandleResult, CommerceKafkaConsumer, ConsumedEvent
from src.streaming.dlq import DLQPublisher, ResilientDLQHandler, read_dlq_messages
from src.streaming.validator import validate_event


def _consumed(raw: bytes, topic: str = "commerce.orders", partition: int = 0, offset: int = 1) -> ConsumedEvent:
    try:
        ev = validate_event(raw)
        err = None
    except Exception as exc:
        ev = None
        err = str(exc)
    return ConsumedEvent(
        topic=topic,
        partition=partition,
        offset=offset,
        key="k1",
        raw_value=raw,
        envelope=ev,
        validation_error=err,
        received_at=datetime(2026, 12, 15, 16, 45, 0, tzinfo=timezone.utc),
    )


def _valid_bytes() -> bytes:
    return json.dumps(
        {
            "event_id": str(uuid.uuid4()),
            "event_type": "product_viewed",
            "event_version": "1.0",
            "event_timestamp": "2026-12-15T10:00:00Z",
            "producer": "test",
            "data": {"customer_id": "c1", "product_id": "p1"},
        }
    ).encode("utf-8")


def test_malformed_json_and_schema_errors_routed_to_dlq():
    sent_dlq = []

    class _FakeDLQProd:
        def produce(self, topic, key, value, on_delivery=None):
            sent_dlq.append((topic, key.decode(), json.loads(value.decode())))
            if on_delivery:
                on_delivery(None, MagicMock())

        def flush(self, timeout=30.0):
            return 0

    dlq_pub = DLQPublisher(KafkaProducerConfig(), producer_factory=lambda c: _FakeDLQProd())
    inner = MagicMock()
    inner.handle_batch.return_value = BatchHandleResult()

    handler = ResilientDLQHandler(inner, dlq_pub, max_retries=2, retry_delay_seconds=0.0)
    bad_json = _consumed(b"{corrupt-json", offset=1)
    bad_schema = _consumed(b'{"event_id":"bad-uuid","event_type":"unknown"}', offset=2)

    res = handler.handle_batch([bad_json, bad_schema])
    assert len(res.dlq_routed) == 2
    assert len(res.failed) == 0
    assert sent_dlq[0][2]["error_category"] == "MALFORMED_JSON"
    assert sent_dlq[1][2]["error_category"] == "SCHEMA_VALIDATION"
    assert sent_dlq[1][2]["original_event_id"] == "bad-uuid"
    inner.handle_batch.assert_not_called()


def test_transient_retry_exhaustion_and_permanent_processing_exception():
    sent_dlq = []

    class _FakeDLQProd:
        def produce(self, topic, key, value, on_delivery=None):
            sent_dlq.append(json.loads(value.decode()))
            if on_delivery:
                on_delivery(None, MagicMock())

        def flush(self, timeout=30.0):
            return 0

    dlq_pub = DLQPublisher(KafkaProducerConfig(), producer_factory=lambda c: _FakeDLQProd())

    # 1. Transient failures exhaust retries -> TRANSIENT_EXHAUSTED
    inner_transient = MagicMock()
    inner_transient.handle_batch.side_effect = ConnectionError("MinIO unreachable")
    h1 = ResilientDLQHandler(inner_transient, dlq_pub, max_retries=2, retry_delay_seconds=0.0)
    r1 = h1.handle_batch([_consumed(_valid_bytes(), offset=10)])
    assert inner_transient.handle_batch.call_count == 3  # 1 initial + 2 retries
    assert len(r1.dlq_routed) == 1
    assert sent_dlq[-1]["error_category"] == "TRANSIENT_EXHAUSTED"
    assert sent_dlq[-1]["retry_attempts"] == 2

    # 2. Permanent ValueError -> immediate PROCESSING_ERROR (no retries)
    inner_perm = MagicMock()
    inner_perm.handle_batch.side_effect = ValueError("Unrecoverable logic bug")
    h2 = ResilientDLQHandler(inner_perm, dlq_pub, max_retries=2, retry_delay_seconds=0.0)
    r2 = h2.handle_batch([_consumed(_valid_bytes(), offset=11)])
    assert inner_perm.handle_batch.call_count == 1
    assert len(r2.dlq_routed) == 1
    assert sent_dlq[-1]["error_category"] == "PROCESSING_ERROR"


def test_dlq_publish_failure_blocks_offset_commit():
    class _BrokenDLQProd:
        def produce(self, topic, key, value, on_delivery=None):
            if on_delivery:
                on_delivery("Broker down", None)

        def flush(self, timeout=30.0):
            return 0

    dlq_pub = DLQPublisher(KafkaProducerConfig(), producer_factory=lambda c: _BrokenDLQProd())
    handler = ResilientDLQHandler(MagicMock(), dlq_pub, max_retries=1, retry_delay_seconds=0.0)

    fake_consumer = MagicMock()
    msg = MagicMock()
    msg.error.return_value = None
    msg.topic.return_value = "commerce.orders"
    msg.partition.return_value = 0
    msg.offset.return_value = 99
    msg.key.return_value = b"o1"
    msg.value.return_value = b"{bad"
    fake_consumer.poll.side_effect = [msg]

    consumer = CommerceKafkaConsumer(
        KafkaConsumerConfig(batch_size=1, poll_timeout_seconds=0.01),
        handler,
        consumer_factory=lambda c: fake_consumer,
    )
    metrics = consumer.run(max_messages=1)
    assert metrics.failed == 1
    assert dlq_pub.metrics.dlq_publish_failures == 1
    fake_consumer.commit.assert_not_called()


def _kafka_reachable() -> bool:
    try:
        with socket.create_connection(("localhost", 9092), timeout=1.5):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _kafka_reachable(), reason="Local Kafka broker not running")
def test_live_dlq_publish_and_inspect():
    dlq_pub = DLQPublisher(KafkaProducerConfig(bootstrap_servers="localhost:9092"))
    marker_id = str(uuid.uuid4())
    bad_payload = json.dumps({"event_id": marker_id, "event_type": "invalid_type"}).encode("utf-8")
    rec = _consumed(bad_payload, topic="commerce.orders", partition=0, offset=12345)

    ok = dlq_pub.publish_dlq(
        rec,
        failure_reason="Unsupported event_type 'invalid_type'",
        error_category="SCHEMA_VALIDATION",
        retry_attempts=0,
    )
    dlq_pub.close()
    assert ok is True

    msgs = read_dlq_messages("localhost:9092", max_messages=50, timeout_seconds=5.0)
    assert any(m.get("original_event_id") == marker_id for m in msgs)
