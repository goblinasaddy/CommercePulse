"""Live end-to-end integration test for the M3.8 streaming pipeline."""

from __future__ import annotations

import json
import os
import socket
import uuid

import pytest
from confluent_kafka import Producer

from src.config.database import MinIOConfig
from src.pipeline.minio_client import MinIOClient
from src.simulator.config import SimulationConfig
from src.simulator.engine import EcommerceEventSimulator
from src.streaming.config import KafkaProducerConfig
from src.streaming.dlq import read_dlq_messages
from src.streaming.producer import CommerceKafkaProducer
from src.streaming.run_streaming_pipeline import run_streaming_pipeline
from src.streaming.topics import ensure_topics


def _infra_reachable() -> bool:
    for host, port in [("localhost", 9092), ("localhost", 9100)]:
        try:
            with socket.create_connection((host, port), timeout=1.5):
                pass
        except OSError:
            return False
    return True


@pytest.mark.skipif(not _infra_reachable(), reason="Kafka or MinIO not running locally")
def test_end_to_end_streaming_with_dlq_and_restart_replay_safety(monkeypatch):
    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")
    monkeypatch.setenv("MINIO_ENDPOINT", "http://localhost:9100")
    monkeypatch.setenv("MINIO_ACCESS_KEY", os.getenv("MINIO_ACCESS_KEY", "minio_admin"))
    monkeypatch.setenv("MINIO_SECRET_KEY", os.getenv("MINIO_SECRET_KEY", "minio_password"))
    monkeypatch.setenv("MINIO_BUCKET", os.getenv("MINIO_BUCKET", "commercepulse-bronze"))
    monkeypatch.setenv("KAFKA_CONSUMER_BATCH_SIZE", "25")
    monkeypatch.setenv("KAFKA_CONSUMER_BATCH_FLUSH_SECONDS", "1.0")

    ensure_topics("localhost:9092")

    # 1. Produce 15 valid events via Simulator + Producer
    p_cfg = KafkaProducerConfig(bootstrap_servers="localhost:9092", linger_ms=5)
    producer = CommerceKafkaProducer(p_cfg)
    EcommerceEventSimulator(
        SimulationConfig(duration_seconds=0, events_per_second=500.0, seed=3801, max_events=15, console_output=False)
    ).run(on_event=producer.publish_event)
    p_metrics = producer.close(timeout_seconds=15.0)
    assert p_metrics.delivered == 15

    # 2. Inject 2 invalid messages directly to commerce.orders to test DLQ routing
    bad_id = str(uuid.uuid4())
    raw_prod = Producer({"bootstrap.servers": "localhost:9092"})
    raw_prod.produce("commerce.orders", key=b"bad1", value=b"{malformed-json-e2e")
    raw_prod.produce(
        "commerce.orders",
        key=b"bad2",
        value=json.dumps({"event_id": bad_id, "event_type": "unknown_evt", "data": {}}).encode("utf-8"),
    )
    raw_prod.flush(10.0)

    # 3. Run integrated streaming consumer on a fresh group
    group = f"m38-e2e-{uuid.uuid4().hex[:8]}"
    m1 = run_streaming_pipeline(
        bootstrap_override="localhost:9092",
        group_id_override=group,
        duration_seconds=8.0,
        max_retries=2,
        retry_delay_seconds=0.2,
    )
    assert m1.consumer.consumed >= 17
    assert m1.bronze.events_persisted >= 15
    assert m1.bronze.minio_write_failures == 0
    assert m1.dlq.dlq_sent >= 2
    assert m1.consumer.commits >= 1

    # Verify DLQ received our invalid schema marker
    dlq_msgs = read_dlq_messages("localhost:9092", max_messages=100, timeout_seconds=5.0)
    assert any(m.get("original_event_id") == bad_id for m in dlq_msgs)

    # Verify MinIO has streaming Parquet files
    minio_client = MinIOClient(
        MinIOConfig(
            endpoint="http://localhost:9100",
            access_key=os.getenv("MINIO_ACCESS_KEY", "minio_admin"),
            secret_key=os.getenv("MINIO_SECRET_KEY", "minio_password"),
            bucket=os.getenv("MINIO_BUCKET", "commercepulse-bronze"),
        )
    )
    assert len(minio_client.list_keys("bronze/streaming/")) >= 1

    # 4. Restart consumer with same group_id: committed offsets prevent duplicate re-consumption
    m2 = run_streaming_pipeline(
        bootstrap_override="localhost:9092",
        group_id_override=group,
        duration_seconds=3.0,
    )
    assert m2.consumer.consumed == 0
    assert m2.bronze.events_persisted == 0
