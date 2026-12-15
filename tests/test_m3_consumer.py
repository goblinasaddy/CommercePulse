"""Unit and live-broker integration tests for the CommercePulse M3.5 Kafka consumer."""

from __future__ import annotations

import socket
import threading
import uuid
from unittest.mock import MagicMock

import pytest

from src.simulator.config import SimulationConfig
from src.simulator.engine import EcommerceEventSimulator
from src.streaming.config import KafkaConsumerConfig, KafkaProducerConfig, load_kafka_consumer_config
from src.streaming.consumer import (
    BatchHandleResult,
    CommerceKafkaConsumer,
    ConsumedEvent,
    LoggingEventHandler,
)
from src.streaming.producer import CommerceKafkaProducer


def _fake_msg(topic: str, partition: int, offset: int, payload: bytes, key: bytes = b"k1"):
    msg = MagicMock()
    msg.error.return_value = None
    msg.topic.return_value = topic
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    msg.key.return_value = key
    msg.value.return_value = payload
    return msg


def _valid_payload(event_type: str = "product_viewed") -> bytes:
    return (
        f'{{"event_id":"{uuid.uuid4()}","event_type":"{event_type}","event_version":"1.0",'
        '"event_timestamp":"2026-12-15T10:00:00Z","producer":"test",'
        '"data":{"customer_id":"c1","product_id":"p1"}}'
    ).encode("utf-8")


def test_consumer_config_disables_auto_commit(monkeypatch):
    monkeypatch.setenv("KAFKA_CONSUMER_GROUP_ID", "custom-group-1")
    cfg = load_kafka_consumer_config()
    assert cfg.group_id == "custom-group-1"
    conf_dict = cfg.to_confluent_dict()
    assert conf_dict["enable.auto.commit"] is False
    assert conf_dict["group.id"] == "custom-group-1"


def test_deserialization_validation_and_manual_commit():
    fake_raw = MagicMock()
    msgs = [_fake_msg("commerce.customer_events", 0, 10, _valid_payload()), _fake_msg("commerce.customer_events", 0, 11, _valid_payload())]
    fake_raw.poll.side_effect = msgs + [None]
    fake_raw.get_watermark_offsets.return_value = (0, 12)

    cfg = KafkaConsumerConfig(batch_size=2, poll_timeout_seconds=0.01)
    consumer = CommerceKafkaConsumer(cfg, LoggingEventHandler(), consumer_factory=lambda c: fake_raw)
    metrics = consumer.run(max_messages=2)

    assert metrics.consumed == 2
    assert metrics.processed == 2
    assert metrics.failed == 0
    assert metrics.commits == 1
    committed_tps = fake_raw.commit.call_args.kwargs["offsets"]
    assert len(committed_tps) == 1
    assert committed_tps[0].offset == 12
    fake_raw.close.assert_called_once()


def test_processing_failure_blocks_offset_commit_for_failed_partition():
    fake_raw = MagicMock()
    bad_json = b"{not-valid-json"
    msgs = [
        _fake_msg("commerce.customer_events", 0, 5, _valid_payload()),
        _fake_msg("commerce.customer_events", 0, 6, bad_json),
        _fake_msg("commerce.orders", 1, 20, _valid_payload()),
    ]
    fake_raw.poll.side_effect = msgs

    cfg = KafkaConsumerConfig(batch_size=3, poll_timeout_seconds=0.01)
    consumer = CommerceKafkaConsumer(cfg, LoggingEventHandler(), consumer_factory=lambda c: fake_raw)
    metrics = consumer.run(max_messages=3)

    assert metrics.consumed == 3
    assert metrics.processed == 2
    assert metrics.failed == 1
    # Only commerce.orders[1] should commit; commerce.customer_events[0] must NOT commit past offset 6
    committed_tps = fake_raw.commit.call_args.kwargs["offsets"]
    assert [(tp.topic, tp.partition, tp.offset) for tp in committed_tps] == [("commerce.orders", 1, 21)]


def test_graceful_shutdown_and_rebalance_revoke():
    fake_raw = MagicMock()
    fake_raw.poll.return_value = None
    handler = MagicMock()
    handler.handle_batch.return_value = BatchHandleResult()

    cfg = KafkaConsumerConfig(poll_timeout_seconds=0.05)
    consumer = CommerceKafkaConsumer(cfg, handler, consumer_factory=lambda c: fake_raw)

    consumer._on_revoke(fake_raw, [])
    handler.on_rebalance_revoke.assert_called_once()

    t = threading.Timer(0.1, consumer.stop)
    t.start()
    consumer.run()
    t.join()
    handler.close.assert_called_once()
    fake_raw.close.assert_called_once()


def _kafka_reachable(host: str = "localhost", port: int = 9092) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.5):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _kafka_reachable(), reason="Local Kafka broker not running on localhost:9092")
def test_live_producer_consumer_integration():
    # 1. Produce 8 unique events with a dedicated seed
    p_cfg = KafkaProducerConfig(bootstrap_servers="localhost:9092", linger_ms=5)
    producer = CommerceKafkaProducer(p_cfg)
    produced_ids: set[str] = set()

    def _track_and_produce(ev):
        produced_ids.add(str(ev.event_id))
        producer.publish_event(ev)

    EcommerceEventSimulator(
        SimulationConfig(duration_seconds=0, events_per_second=500.0, seed=3501, max_events=8, console_output=False)
    ).run(on_event=_track_and_produce)
    p_metrics = producer.close(timeout_seconds=15.0)
    assert p_metrics.delivered == 8

    # 2. Consume from a fresh consumer group and verify all 8 produced event_ids are received
    seen_ids: set[str] = set()

    class _CollectorHandler:
        def handle_batch(self, records: list[ConsumedEvent]) -> BatchHandleResult:
            res = BatchHandleResult()
            for r in records:
                if r.envelope is not None:
                    seen_ids.add(str(r.envelope.event_id))
                    res.succeeded.append(r)
                else:
                    res.failed.append((r, r.validation_error or "invalid"))
            return res

        def on_rebalance_revoke(self) -> None:
            return None

        def close(self) -> None:
            return None

    group = f"m35-live-test-{uuid.uuid4().hex[:8]}"
    c_cfg = KafkaConsumerConfig(
        bootstrap_servers="localhost:9092",
        group_id=group,
        batch_size=10,
        batch_flush_interval_seconds=1.0,
        poll_timeout_seconds=0.5,
    )
    consumer = CommerceKafkaConsumer(c_cfg, _CollectorHandler())
    c_metrics = consumer.run(duration_seconds=8.0)

    assert c_metrics.consumed >= 8
    assert produced_ids.issubset(seen_ids)
