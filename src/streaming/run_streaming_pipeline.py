"""Integrated M3.8 streaming pipeline: Kafka Consumer -> Validation/Retry/DLQ -> MinIO Bronze."""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
from dataclasses import dataclass
from pathlib import Path

from src.config.database import load_minio_config
from src.pipeline.minio_client import MinIOClient
from src.streaming.bronze_sink import BronzeSinkMetrics, MinIOBronzeEventHandler
from src.streaming.config import load_kafka_consumer_config, load_kafka_producer_config
from src.streaming.consumer import CommerceKafkaConsumer, ConsumerMetrics
from src.streaming.dlq import DLQMetrics, DLQPublisher, ResilientDLQHandler
from src.streaming.topics import ensure_topics

logger = logging.getLogger("commercepulse.streaming_pipeline")


@dataclass(frozen=True)
class StreamingPipelineMetrics:
    """Consolidated observability snapshot across consumer, Bronze sink, and DLQ."""

    consumer: ConsumerMetrics
    bronze: BronzeSinkMetrics
    dlq: DLQMetrics


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def run_streaming_pipeline(
    *,
    env_file: Path | None = None,
    bootstrap_override: str | None = None,
    group_id_override: str | None = None,
    max_messages: int | None = None,
    duration_seconds: float | None = None,
    ensure_topics_exist: bool = False,
    max_retries: int = 3,
    retry_delay_seconds: float = 1.0,
) -> StreamingPipelineMetrics:
    """Run the integrated Kafka -> MinIO Bronze + DLQ streaming consumer pipeline."""
    consumer_cfg = load_kafka_consumer_config(
        env_file=env_file,
        bootstrap_override=bootstrap_override,
        group_id_override=group_id_override,
    )
    producer_cfg = load_kafka_producer_config(
        env_file=env_file,
        bootstrap_override=consumer_cfg.bootstrap_servers,
    )
    minio_cfg = load_minio_config(env_file=env_file)

    if ensure_topics_exist:
        ensure_topics(consumer_cfg.bootstrap_servers)

    minio_client = MinIOClient(
        minio_cfg,
        max_retries=max_retries,
        retry_delay_seconds=retry_delay_seconds,
    )
    bronze_handler = MinIOBronzeEventHandler(minio_client)
    dlq_publisher = DLQPublisher(producer_cfg)
    resilient_handler = ResilientDLQHandler(
        bronze_handler,
        dlq_publisher,
        max_retries=max_retries,
        retry_delay_seconds=retry_delay_seconds,
    )
    consumer = CommerceKafkaConsumer(consumer_cfg, resilient_handler)

    def _handle_signal(signum, _frame) -> None:
        logger.info("Received signal %s; shutting down streaming pipeline gracefully...", signum)
        consumer.stop()

    try:
        signal.signal(signal.SIGINT, _handle_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _handle_signal)
    except ValueError:
        # Signal registration is only permitted in the main thread
        pass

    logger.info(
        "Streaming consumer started (bootstrap=%s, group=%s, bucket=%s)",
        consumer_cfg.bootstrap_servers,
        consumer_cfg.group_id,
        minio_cfg.bucket,
    )
    c_metrics = consumer.run(max_messages=max_messages, duration_seconds=duration_seconds)
    return StreamingPipelineMetrics(
        consumer=c_metrics,
        bronze=bronze_handler.metrics,
        dlq=dlq_publisher.metrics,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the integrated CommercePulse Kafka -> MinIO Bronze + DLQ streaming pipeline."
    )
    parser.add_argument("--bootstrap-server", type=str, default=None, help="Override KAFKA_BOOTSTRAP_SERVERS.")
    parser.add_argument("--group-id", type=str, default=None, help="Override KAFKA_CONSUMER_GROUP_ID.")
    parser.add_argument("--max-messages", type=int, default=None, help="Stop after consuming N messages.")
    parser.add_argument("--duration", type=float, default=None, help="Stop after N seconds.")
    parser.add_argument("--env-file", type=Path, default=None, help="Optional .env file path.")
    parser.add_argument("--ensure-topics", action="store_true", help="Ensure M3.2 topics exist before subscribing.")
    parser.add_argument("--max-retries", type=int, default=int(os.getenv("PIPELINE_MAX_RETRIES", "3")))
    parser.add_argument("--retry-delay", type=float, default=float(os.getenv("PIPELINE_RETRY_DELAY_SECONDS", "1.0")))
    parser.add_argument("--log-level", type=str, default=os.getenv("LOG_LEVEL", "INFO"))
    args = parser.parse_args(argv)

    _configure_logging(args.log_level)

    m = run_streaming_pipeline(
        env_file=args.env_file,
        bootstrap_override=args.bootstrap_server,
        group_id_override=args.group_id,
        max_messages=args.max_messages,
        duration_seconds=args.duration,
        ensure_topics_exist=args.ensure_topics,
        max_retries=args.max_retries,
        retry_delay_seconds=args.retry_delay,
    )

    print("\n=== M3 STREAMING PIPELINE SUMMARY ===")
    print(f"Consumed           : {m.consumer.consumed}")
    print(f"Bronze Persisted   : {m.bronze.events_persisted}")
    print(f"MinIO Writes (OK)  : {m.bronze.minio_write_successes}")
    print(f"MinIO Writes (Err) : {m.bronze.minio_write_failures}")
    print(f"Avg Flush (ms)     : {m.bronze.avg_flush_ms:.2f}")
    print(f"DLQ Routed         : {m.dlq.dlq_sent}")
    print(f"Retries Attempted  : {m.dlq.retries_attempted}")
    print(f"Offset Commits     : {m.consumer.commits}")
    print(f"By Topic           : {dict(sorted(m.consumer.events_by_topic.items()))}")
    print(f"Partition Lag      : {dict(sorted(m.consumer.lag_by_partition.items()))}")
    return 1 if m.dlq.dlq_publish_failures > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
