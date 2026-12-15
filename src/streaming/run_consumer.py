"""CLI entrypoint for the M3.5 CommercePulse Kafka consumer."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
from pathlib import Path

from src.streaming.config import load_kafka_consumer_config
from src.streaming.consumer import CommerceKafkaConsumer, LoggingEventHandler

logger = logging.getLogger("commercepulse.kafka_consumer")


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the M3.5 CommercePulse Kafka consumer.")
    parser.add_argument("--bootstrap-server", type=str, default=None, help="Override KAFKA_BOOTSTRAP_SERVERS.")
    parser.add_argument("--group-id", type=str, default=None, help="Override KAFKA_CONSUMER_GROUP_ID.")
    parser.add_argument("--max-messages", type=int, default=None, help="Stop after consuming N messages.")
    parser.add_argument("--duration", type=float, default=None, help="Stop after N seconds.")
    parser.add_argument("--env-file", type=Path, default=None, help="Optional .env file path.")
    parser.add_argument("--log-level", type=str, default="INFO", help="Logging level.")
    args = parser.parse_args(argv)

    _configure_logging(args.log_level)

    config = load_kafka_consumer_config(
        env_file=args.env_file,
        bootstrap_override=args.bootstrap_server,
        group_id_override=args.group_id,
    )
    consumer = CommerceKafkaConsumer(config, LoggingEventHandler())

    def _handle_signal(signum, _frame) -> None:
        logger.info("Received signal %s; stopping consumer gracefully...", signum)
        consumer.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    logger.info("Starting consumer group='%s' on topics=%s", config.group_id, config.topics)
    metrics = consumer.run(max_messages=args.max_messages, duration_seconds=args.duration)

    print("\n=== KAFKA CONSUMER SUMMARY ===")
    print(f"Consumed         : {metrics.consumed}")
    print(f"Processed        : {metrics.processed}")
    print(f"Failed           : {metrics.failed}")
    print(f"Commits          : {metrics.commits}")
    print(f"Avg Latency (ms) : {metrics.avg_latency_ms:.2f}")
    print(f"By Topic         : {dict(sorted(metrics.events_by_topic.items()))}")
    print(f"Partition Lag    : {dict(sorted(metrics.lag_by_partition.items()))}")
    return 1 if metrics.failed > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
