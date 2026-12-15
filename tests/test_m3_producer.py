"""Unit and live-broker integration tests for the CommercePulse M3.4 Kafka producer."""

from __future__ import annotations

import json
import socket
import uuid
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.simulator.config import SimulationConfig
from src.simulator.engine import EcommerceEventSimulator
from src.streaming.config import KafkaProducerConfig
from src.streaming.producer import CommerceKafkaProducer
from src.streaming.validator import EventValidationError


class FakeConfluentProducer:
    """In-memory mock of confluent_kafka.Producer for deterministic unit tests."""

    def __init__(self, conf: dict[str, object], *, fail_with: str | None = None) -> None:
        self.conf = conf
        self.fail_with = fail_with
        self.produced: list[tuple[str, bytes, bytes, object]] = []
        self.flushed = False

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
        self.produced.append((topic, key, value, on_delivery))

    def poll(self, timeout: float = 0) -> int:
        return 0

    def flush(self, timeout: float = 30.0) -> int:
        self.flushed = True
        for topic, _key, _value, cb in self.produced:
            if cb is not None:
                if self.fail_with:
                    cb(self.fail_with, None)
                else:
                    msg = MagicMock()
                    msg.topic.return_value = topic
                    cb(None, msg)
        return 0


def _sample_event(event_type: str, data: dict) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_version": "1.0",
        "event_timestamp": "2026-12-15T10:00:00Z",
        "producer": "commercepulse-test",
        "data": data,
    }


def test_topic_routing_partition_keys_and_json_serialization():
    fake = FakeConfluentProducer({})
    prod = CommerceKafkaProducer(KafkaProducerConfig(), producer_factory=lambda c: fake)

    events = [
        _sample_event(
            "order_shipped",
            {
                "order_id": "ord-1",
                "customer_id": "cust-1",
                "order_status": "shipped",
                "shipped_at": "2026-12-15T10:00:00Z",
            },
        ),
        _sample_event(
            "payment_completed",
            {
                "order_id": "ord-1",
                "payment_sequential": 1,
                "payment_type": "credit_card",
                "payment_installments": 2,
                "payment_value": "99.90",
                "currency": "BRL",
                "completed_at": "2026-12-15T10:00:01Z",
            },
        ),
        _sample_event(
            "stock_increased",
            {"product_id": "prod-9", "quantity_delta": 5, "new_stock_level": 25},
        ),
        _sample_event(
            "product_viewed",
            {"customer_id": "cust-7", "product_id": "prod-9"},
        ),
    ]
    for ev in events:
        prod.publish_event(ev)

    metrics = prod.close()
    assert metrics.attempted == 4
    assert metrics.delivered == 4
    assert metrics.failed == 0
    assert fake.flushed is True

    routed = [(t, k.decode("utf-8"), json.loads(v.decode("utf-8"))) for t, k, v, _ in fake.produced]
    assert routed[0][0] == "commerce.orders" and routed[0][1] == "ord-1"
    assert routed[1][0] == "commerce.payments" and routed[1][1] == "ord-1"
    assert routed[2][0] == "commerce.inventory" and routed[2][1] == "prod-9"
    assert routed[3][0] == "commerce.customer_events" and routed[3][1] == "cust-7"
    assert routed[1][2]["data"]["payment_value"] == "99.90"


def test_invalid_event_rejected_before_produce():
    fake = FakeConfluentProducer({})
    prod = CommerceKafkaProducer(KafkaProducerConfig(), producer_factory=lambda c: fake)

    with pytest.raises(EventValidationError):
        prod.publish_event({"event_id": "bad", "event_type": "unknown", "data": {}})

    assert prod.metrics.attempted == 0
    assert len(fake.produced) == 0


def test_delivery_callback_failure_tracking():
    fake = FakeConfluentProducer({}, fail_with="Broker: Message timed out")
    prod = CommerceKafkaProducer(KafkaProducerConfig(), producer_factory=lambda c: fake)

    prod.publish_event(_sample_event("product_viewed", {"customer_id": "c1", "product_id": "p1"}))
    metrics = prod.close()
    assert metrics.attempted == 1
    assert metrics.delivered == 0
    assert metrics.failed == 1
    assert len(metrics.errors) == 1
    assert "timed out" in metrics.errors[0]


def test_buffer_error_retry_and_flush():
    mock_raw = MagicMock()
    calls = {"n": 0}

    def _produce_side_effect(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise BufferError("Local: Queue full")
        msg = MagicMock()
        msg.topic.return_value = kwargs["topic"]
        kwargs["on_delivery"](None, msg)

    mock_raw.produce.side_effect = _produce_side_effect
    mock_raw.flush.return_value = 0

    prod = CommerceKafkaProducer(KafkaProducerConfig(), producer_factory=lambda c: mock_raw)
    prod.publish_event(_sample_event("product_viewed", {"customer_id": "c1", "product_id": "p1"}))
    metrics = prod.close()

    assert calls["n"] == 2
    assert metrics.delivered == 1
    assert metrics.failed == 0
    mock_raw.flush.assert_called_once()


def test_simulator_integration_with_jsonl_and_producer(tmp_path: Path):
    fake = FakeConfluentProducer({})
    prod = CommerceKafkaProducer(KafkaProducerConfig(), producer_factory=lambda c: fake)
    jsonl_out = tmp_path / "sim_mirror.jsonl"

    sim_cfg = SimulationConfig(
        duration_seconds=0,
        events_per_second=1000.0,
        seed=42,
        max_events=25,
        output_path=jsonl_out,
        console_output=False,
    )
    summary = EcommerceEventSimulator(sim_cfg).run(on_event=prod.publish_event)
    metrics = prod.close()

    assert summary.total_events == 25
    assert metrics.attempted == 25
    assert metrics.delivered == 25
    assert metrics.failed == 0
    assert len(jsonl_out.read_text(encoding="utf-8").strip().splitlines()) == 25


def _kafka_reachable(host: str = "localhost", port: int = 9092) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.5):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _kafka_reachable(), reason="Local Kafka broker not running on localhost:9092")
def test_live_kafka_producer_roundtrip():
    cfg = KafkaProducerConfig(bootstrap_servers="localhost:9092", linger_ms=5)
    prod = CommerceKafkaProducer(cfg)
    sim_cfg = SimulationConfig(
        duration_seconds=0,
        events_per_second=500.0,
        seed=777,
        max_events=12,
        console_output=False,
    )
    EcommerceEventSimulator(sim_cfg).run(on_event=prod.publish_event)
    metrics = prod.close(timeout_seconds=15.0)

    assert metrics.attempted == 12
    assert metrics.delivered == 12
    assert metrics.failed == 0
    assert metrics.avg_latency_ms >= 0.0
    assert sum(metrics.events_by_topic.values()) == 12
