"""Environment-based Kafka producer configuration for CommercePulse M3.4."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _parse_bool(raw: str) -> bool:
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class KafkaProducerConfig:
    """Reliable confluent-kafka producer settings loaded from environment variables."""

    bootstrap_servers: str = "localhost:9092"
    client_id: str = "commercepulse-event-producer"
    acks: str = "all"
    enable_idempotence: bool = True
    retries: int = 5
    retry_backoff_ms: int = 200
    delivery_timeout_ms: int = 30_000
    request_timeout_ms: int = 10_000
    linger_ms: int = 10
    compression_type: str = "snappy"
    flush_timeout_seconds: float = 30.0

    def to_confluent_dict(self) -> dict[str, object]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "acks": self.acks,
            "enable.idempotence": self.enable_idempotence,
            "retries": self.retries,
            "retry.backoff.ms": self.retry_backoff_ms,
            "delivery.timeout.ms": self.delivery_timeout_ms,
            "request.timeout.ms": self.request_timeout_ms,
            "linger.ms": self.linger_ms,
            "compression.type": self.compression_type,
        }


def load_kafka_producer_config(
    env_file: Path | None = None,
    *,
    bootstrap_override: str | None = None,
) -> KafkaProducerConfig:
    """Load Kafka producer settings from environment variables and optional .env file."""
    load_dotenv(dotenv_path=env_file or (PROJECT_ROOT / ".env"), override=False)

    bootstrap = (
        bootstrap_override.strip()
        if bootstrap_override and bootstrap_override.strip()
        else os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").strip()
    )
    if not bootstrap:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS cannot be empty.")

    return KafkaProducerConfig(
        bootstrap_servers=bootstrap,
        client_id=os.getenv("KAFKA_CLIENT_ID", "commercepulse-event-producer").strip()
        or "commercepulse-event-producer",
        acks=os.getenv("KAFKA_PRODUCER_ACKS", "all").strip() or "all",
        enable_idempotence=_parse_bool(os.getenv("KAFKA_PRODUCER_ENABLE_IDEMPOTENCE", "true")),
        retries=int(os.getenv("KAFKA_PRODUCER_RETRIES", "5").strip()),
        retry_backoff_ms=int(os.getenv("KAFKA_PRODUCER_RETRY_BACKOFF_MS", "200").strip()),
        delivery_timeout_ms=int(os.getenv("KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS", "30000").strip()),
        request_timeout_ms=int(os.getenv("KAFKA_PRODUCER_REQUEST_TIMEOUT_MS", "10000").strip()),
        linger_ms=int(os.getenv("KAFKA_PRODUCER_LINGER_MS", "10").strip()),
        compression_type=os.getenv("KAFKA_PRODUCER_COMPRESSION_TYPE", "snappy").strip() or "snappy",
        flush_timeout_seconds=float(os.getenv("KAFKA_PRODUCER_FLUSH_TIMEOUT_SECONDS", "30.0").strip()),
    )


DEFAULT_DOMAIN_TOPICS: tuple[str, ...] = (
    "commerce.orders",
    "commerce.payments",
    "commerce.inventory",
    "commerce.customer_events",
)


@dataclass(frozen=True)
class KafkaConsumerConfig:
    """Reliable confluent-kafka consumer settings with auto-commit disabled."""

    bootstrap_servers: str = "localhost:9092"
    group_id: str = "commercepulse-bronze-consumer"
    topics: tuple[str, ...] = DEFAULT_DOMAIN_TOPICS
    auto_offset_reset: str = "earliest"
    poll_timeout_seconds: float = 1.0
    batch_size: int = 500
    batch_flush_interval_seconds: float = 5.0
    session_timeout_ms: int = 30_000
    max_poll_interval_ms: int = 300_000

    def to_confluent_dict(self) -> dict[str, object]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": self.auto_offset_reset,
            "enable.auto.commit": False,
            "session.timeout.ms": self.session_timeout_ms,
            "max.poll.interval.ms": self.max_poll_interval_ms,
        }


def load_kafka_consumer_config(
    env_file: Path | None = None,
    *,
    bootstrap_override: str | None = None,
    group_id_override: str | None = None,
) -> KafkaConsumerConfig:
    """Load Kafka consumer settings from environment variables and optional .env file."""
    load_dotenv(dotenv_path=env_file or (PROJECT_ROOT / ".env"), override=False)

    bootstrap = (
        bootstrap_override.strip()
        if bootstrap_override and bootstrap_override.strip()
        else os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").strip()
    )
    if not bootstrap:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS cannot be empty.")

    group_id = (
        group_id_override.strip()
        if group_id_override and group_id_override.strip()
        else os.getenv("KAFKA_CONSUMER_GROUP_ID", "commercepulse-bronze-consumer").strip()
    )
    if not group_id:
        raise ValueError("KAFKA_CONSUMER_GROUP_ID cannot be empty.")

    raw_topics = os.getenv("KAFKA_CONSUMER_TOPICS", "").strip()
    topics = (
        tuple(t.strip() for t in raw_topics.split(",") if t.strip())
        if raw_topics
        else DEFAULT_DOMAIN_TOPICS
    )

    batch_size = int(os.getenv("KAFKA_CONSUMER_BATCH_SIZE", "500").strip())
    if batch_size <= 0:
        raise ValueError("KAFKA_CONSUMER_BATCH_SIZE must be > 0.")

    return KafkaConsumerConfig(
        bootstrap_servers=bootstrap,
        group_id=group_id,
        topics=topics,
        auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest").strip() or "earliest",
        poll_timeout_seconds=float(os.getenv("KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS", "1.0").strip()),
        batch_size=batch_size,
        batch_flush_interval_seconds=float(
            os.getenv("KAFKA_CONSUMER_BATCH_FLUSH_SECONDS", "5.0").strip()
        ),
        session_timeout_ms=int(os.getenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "30000").strip()),
        max_poll_interval_ms=int(os.getenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "300000").strip()),
    )
