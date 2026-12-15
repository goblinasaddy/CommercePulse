"""Reusable Kafka topic configurations and idempotent topic creation utility."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from dataclasses import dataclass, field

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

logger = logging.getLogger(__name__)

SEVEN_DAYS_MS = str(7 * 24 * 60 * 60 * 1000)  # 604800000 ms


@dataclass(frozen=True)
class TopicConfig:
    """Declarative Kafka topic specification."""

    name: str
    partitions: int
    replication_factor: int
    partition_key: str
    description: str
    configs: dict[str, str] = field(
        default_factory=lambda: {
            "retention.ms": SEVEN_DAYS_MS,
            "cleanup.policy": "delete",
        }
    )


COMMERCE_TOPICS: tuple[TopicConfig, ...] = (
    TopicConfig(
        name="commerce.orders",
        partitions=3,
        replication_factor=1,
        partition_key="order_id",
        description="Order lifecycle events (created, cancelled, shipped, delivered).",
    ),
    TopicConfig(
        name="commerce.payments",
        partitions=3,
        replication_factor=1,
        partition_key="order_id",
        description="Payment lifecycle events (initiated, completed, failed, refunded).",
    ),
    TopicConfig(
        name="commerce.inventory",
        partitions=3,
        replication_factor=1,
        partition_key="product_id",
        description="Product stock mutation and reservation events.",
    ),
    TopicConfig(
        name="commerce.customer_events",
        partitions=3,
        replication_factor=1,
        partition_key="customer_id",
        description="Customer browsing, cart, and checkout behavioral events.",
    ),
    TopicConfig(
        name="commerce.dlq",
        partitions=1,
        replication_factor=1,
        partition_key="event_id",
        description="Dead-letter queue for malformed or unprocessable events.",
    ),
)

TOPIC_MAP: dict[str, TopicConfig] = {t.name: t for t in COMMERCE_TOPICS}


def ensure_topics(
    bootstrap_servers: str,
    topics: tuple[TopicConfig, ...] = COMMERCE_TOPICS,
    *,
    timeout_seconds: float = 10.0,
) -> dict[str, str]:
    """Idempotently create configured Kafka topics if they do not already exist.

    Returns a mapping of `{topic_name: 'created' | 'already_exists'}`.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=timeout_seconds)
    existing = set(metadata.topics.keys())

    results: dict[str, str] = {}
    to_create: list[NewTopic] = []

    for topic in topics:
        if topic.name in existing:
            results[topic.name] = "already_exists"
        else:
            to_create.append(
                NewTopic(
                    topic=topic.name,
                    num_partitions=topic.partitions,
                    replication_factor=topic.replication_factor,
                    config=dict(topic.configs),
                )
            )

    if to_create:
        futures = admin.create_topics(to_create, request_timeout=timeout_seconds)
        for topic_name, future in futures.items():
            try:
                future.result(timeout=timeout_seconds)
                results[topic_name] = "created"
                logger.info("Created Kafka topic '%s'", topic_name)
            except KafkaException as exc:
                err_str = str(exc)
                if "TOPIC_ALREADY_EXISTS" in err_str:
                    results[topic_name] = "already_exists"
                else:
                    raise

    return results


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    )
    parser = argparse.ArgumentParser(description="Create CommercePulse Kafka topics idempotently.")
    parser.add_argument(
        "--bootstrap-server",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (defaults to KAFKA_BOOTSTRAP_SERVERS or localhost:9092).",
    )
    args = parser.parse_args(argv)

    outcomes = ensure_topics(args.bootstrap_server)
    for name in [t.name for t in COMMERCE_TOPICS]:
        cfg = TOPIC_MAP[name]
        print(
            f"{name:<26} | partitions={cfg.partitions} | rf={cfg.replication_factor} | "
            f"key={cfg.partition_key:<11} | status={outcomes[name]}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
