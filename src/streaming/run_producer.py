"""CLI integrating the standalone M3.3 simulator with the M3.4 Kafka producer."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
from pathlib import Path

from src.simulator.config import DEFAULT_FLOW_WEIGHTS, SimulationConfig
from src.simulator.engine import EcommerceEventSimulator
from src.streaming.config import load_kafka_producer_config
from src.streaming.producer import CommerceKafkaProducer
from src.streaming.topics import ensure_topics

logger = logging.getLogger("commercepulse.kafka_producer")


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the CommercePulse event simulator and stream events to Kafka."
    )
    parser.add_argument("--duration", type=float, default=5.0, help="Simulation duration in seconds (0 = unlimited until --max-events or Ctrl+C).")
    parser.add_argument("--rate", type=float, default=10.0, help="Target events per second.")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    parser.add_argument("--max-events", type=int, default=None, help="Optional max event count.")
    parser.add_argument("--output", type=Path, default=None, help="Optional JSONL mirror output path.")
    parser.add_argument("--no-console", action="store_true", help="Suppress printing JSON events to stdout.")
    parser.add_argument("--bootstrap-server", type=str, default=None, help="Override KAFKA_BOOTSTRAP_SERVERS.")
    parser.add_argument("--env-file", type=Path, default=None, help="Optional .env file path.")
    parser.add_argument("--ensure-topics", action="store_true", help="Idempotently ensure M3.2 topics exist before producing.")
    parser.add_argument("--log-level", type=str, default="INFO", help="Logging level.")
    args = parser.parse_args(argv)

    _configure_logging(args.log_level)

    try:
        sim_config = SimulationConfig(
            duration_seconds=args.duration,
            events_per_second=args.rate,
            seed=args.seed,
            max_events=args.max_events,
            output_path=args.output,
            console_output=not args.no_console,
            flow_weights=dict(DEFAULT_FLOW_WEIGHTS),
            log_level=args.log_level,
        )
        kafka_config = load_kafka_producer_config(
            env_file=args.env_file,
            bootstrap_override=args.bootstrap_server,
        )
    except ValueError as exc:
        logger.error("Configuration error: %s", exc)
        return 1

    if args.ensure_topics:
        ensure_topics(kafka_config.bootstrap_servers)

    simulator = EcommerceEventSimulator(sim_config)
    producer = CommerceKafkaProducer(kafka_config)

    def _handle_signal(signum, _frame) -> None:
        logger.info("Received signal %s; stopping simulator and flushing Kafka producer...", signum)
        simulator.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    logger.info(
        "Streaming simulated events to Kafka (%s) at %.2f ev/s (seed=%s)",
        kafka_config.bootstrap_servers,
        sim_config.events_per_second,
        sim_config.seed,
    )

    try:
        sim_summary = simulator.run(on_event=producer.publish_event)
    finally:
        metrics = producer.close()

    print("\n=== KAFKA PRODUCER SUMMARY ===")
    print(f"Attempted        : {metrics.attempted}")
    print(f"Delivered        : {metrics.delivered}")
    print(f"Failed           : {metrics.failed}")
    print(f"Avg Latency (ms) : {metrics.avg_latency_ms:.2f}")
    print(f"Max Latency (ms) : {metrics.max_latency_ms:.2f}")
    print(f"By Topic         : {dict(sorted(metrics.events_by_topic.items()))}")
    print(f"Sim Elapsed (s)  : {sim_summary.elapsed_seconds:.2f}")
    return 1 if metrics.failed > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
