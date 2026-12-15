"""Unit and live Kafka->MinIO integration tests for M3.6 Bronze streaming."""

from __future__ import annotations

import io
import json
import os
import socket
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest

from src.config.database import MinIOConfig
from src.pipeline.minio_client import MinIOClient
from src.simulator.config import SimulationConfig
from src.simulator.engine import EcommerceEventSimulator
from src.streaming.bronze_sink import MinIOBronzeEventHandler
from src.streaming.config import KafkaConsumerConfig, KafkaProducerConfig
from src.streaming.consumer import CommerceKafkaConsumer, ConsumedEvent
from src.streaming.producer import CommerceKafkaProducer
from src.streaming.validator import validate_event


class InMemoryMinIOClient:
    """In-memory mock of MinIOClient preserving Snappy Parquet bytes."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def ensure_bucket_exists(self) -> None:
        return None

    def write_parquet(self, key: str, df: pd.DataFrame) -> int:
        buf = io.BytesIO()
        df.to_parquet(buf, engine="pyarrow", index=False, compression="snappy")
        payload = buf.getvalue()
        self.objects[key] = payload
        return len(payload)

    def read_df(self, key: str) -> pd.DataFrame:
        return pd.read_parquet(io.BytesIO(self.objects[key]))


def _make_consumed(topic: str, partition: int, offset: int, event_id: str | None = None, late_ts: str | None = None) -> ConsumedEvent:
    eid = event_id or str(uuid.uuid4())
    ev = validate_event(
        {
            "event_id": eid,
            "event_type": "product_viewed",
            "event_version": "1.0",
            "event_timestamp": late_ts or "2026-12-15T10:00:00Z",
            "producer": "test-sim",
            "data": {"customer_id": "c1", "product_id": "p1"},
        }
    )
    return ConsumedEvent(
        topic=topic,
        partition=partition,
        offset=offset,
        key="c1",
        raw_value=ev.to_json().encode("utf-8"),
        envelope=ev,
        validation_error=None,
        received_at=datetime(2026, 12, 15, 16, 30, 0, tzinfo=timezone.utc),
    )


def test_parquet_output_partitioning_envelope_and_late_events():
    minio = InMemoryMinIOClient()
    handler = MinIOBronzeEventHandler(minio)  # type: ignore[arg-type]

    late_event = _make_consumed("commerce.customer_events", 0, 1, late_ts="2026-12-01T08:00:00Z")
    normal_event = _make_consumed("commerce.customer_events", 0, 2)
    res = handler.handle_batch([late_event, normal_event])

    assert len(res.succeeded) == 2
    assert len(res.failed) == 0
    assert len(minio.objects) == 1

    key = next(iter(minio.objects.keys()))
    assert key.startswith("bronze/streaming/customer_events/year=2026/month=12/day=15/hour=16/part-")
    assert key.endswith(".parquet")

    df = minio.read_df(key)
    assert len(df) == 2
    assert set(df.columns) >= {
        "event_id",
        "event_type",
        "event_version",
        "event_timestamp",
        "producer",
        "data",
        "_kafka_topic",
        "_kafka_partition",
        "_kafka_offset",
        "_ingested_at",
    }
    assert json.loads(df.iloc[0]["data"])["customer_id"] == "c1"


def test_replay_deterministic_naming_and_batch_deduplication():
    minio = InMemoryMinIOClient()
    handler = MinIOBronzeEventHandler(minio)  # type: ignore[arg-type]

    dup_id = str(uuid.uuid4())
    r1 = _make_consumed("commerce.customer_events", 0, 5, event_id=dup_id)
    r2 = _make_consumed("commerce.customer_events", 0, 6, event_id=dup_id)
    handler.handle_batch([r1, r2])
    assert len(minio.objects) == 1
    key1 = next(iter(minio.objects.keys()))
    assert len(minio.read_df(key1)) == 1
    assert handler.metrics.duplicates_dropped_in_batch == 1

    # Replaying exact same batch overwrites deterministic key instead of creating duplicate files
    handler.handle_batch([r1, r2])
    assert len(minio.objects) == 1


def test_minio_outage_prevents_offset_commit():
    broken_minio = MagicMock()
    broken_minio.write_parquet.side_effect = ConnectionError("MinIO down")
    handler = MinIOBronzeEventHandler(broken_minio)

    fake_consumer = MagicMock()
    ev = _make_consumed("commerce.customer_events", 0, 10)
    msg = MagicMock()
    msg.error.return_value = None
    msg.topic.return_value = ev.topic
    msg.partition.return_value = ev.partition
    msg.offset.return_value = ev.offset
    msg.key.return_value = b"c1"
    msg.value.return_value = ev.raw_value
    fake_consumer.poll.side_effect = [msg]

    cfg = KafkaConsumerConfig(batch_size=1, poll_timeout_seconds=0.01)
    consumer = CommerceKafkaConsumer(cfg, handler, consumer_factory=lambda c: fake_consumer)
    metrics = consumer.run(max_messages=1)

    assert metrics.failed == 1
    assert handler.metrics.minio_write_failures == 1
    fake_consumer.commit.assert_not_called()


def _infra_reachable() -> bool:
    for host, port in [("localhost", 9092), ("localhost", 9100)]:
        try:
            with socket.create_connection((host, port), timeout=1.5):
                pass
        except OSError:
            return False
    return True


@pytest.mark.skipif(not _infra_reachable(), reason="Kafka or MinIO not running locally")
def test_live_kafka_to_minio_streaming_integration(monkeypatch):
    monkeypatch.setenv("NO_PROXY", "localhost,127.0.0.1")

    # 1. Produce 10 unique events
    p_cfg = KafkaProducerConfig(bootstrap_servers="localhost:9092", linger_ms=5)
    producer = CommerceKafkaProducer(p_cfg)
    produced_ids: set[str] = set()

    def _pub(ev):
        produced_ids.add(str(ev.event_id))
        producer.publish_event(ev)

    EcommerceEventSimulator(
        SimulationConfig(duration_seconds=0, events_per_second=500.0, seed=3601, max_events=10, console_output=False)
    ).run(on_event=_pub)
    assert producer.close(timeout_seconds=15.0).delivered == 10

    # 2. Consume from Kafka and write Snappy Parquet to MinIO
    minio_cfg = MinIOConfig(
        endpoint="http://localhost:9100",
        access_key=os.getenv("MINIO_ACCESS_KEY", "minio_admin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minio_password"),
        bucket=os.getenv("MINIO_BUCKET", "commercepulse-bronze"),
    )
    minio_client = MinIOClient(minio_cfg, max_retries=3, retry_delay_seconds=0.5)
    handler = MinIOBronzeEventHandler(minio_client)

    group = f"m36-live-minio-{uuid.uuid4().hex[:8]}"
    c_cfg = KafkaConsumerConfig(
        bootstrap_servers="localhost:9092",
        group_id=group,
        batch_size=20,
        batch_flush_interval_seconds=1.5,
        poll_timeout_seconds=0.5,
    )
    consumer = CommerceKafkaConsumer(c_cfg, handler)
    c_metrics = consumer.run(duration_seconds=8.0)

    assert c_metrics.processed >= 10
    assert handler.metrics.events_persisted >= 10
    assert handler.metrics.minio_write_failures == 0
    assert c_metrics.commits >= 1

    # Verify at least one streaming Parquet file exists in MinIO and contains valid envelope columns
    keys = minio_client.list_keys("bronze/streaming/")
    assert len(keys) >= 1
    sample_df = minio_client.read_parquet_if_exists(keys[-1])
    assert sample_df is not None and not sample_df.empty
    assert "event_id" in sample_df.columns and "data" in sample_df.columns
