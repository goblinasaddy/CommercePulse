"""CLI entrypoint for the CommercePulse M3.3 standalone e-commerce event simulator."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
from pathlib import Path

from src.simulator.config import DEFAULT_FLOW_WEIGHTS, SimulationConfig
from src.simulator.engine import EcommerceEventSimulator

logger = logging.getLogger("commercepulse.simulator")


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate realistic, M3.2-compliant e-commerce events (Kafka-independent)."
    )
    parser.add_argument("--duration", type=float, default=5.0, help="Simulation duration in seconds (0 = unlimited until --max-events or Ctrl+C).")
    parser.add_argument("--rate", type=float, default=10.0, help="Target events per second.")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    parser.add_argument("--max-events", type=int, default=None, help="Optional maximum event count.")
    parser.add_argument("--output", type=Path, default=None, help="Optional JSONL output file path.")
    parser.add_argument("--no-console", action="store_true", help="Disable printing JSON events to stdout.")
    parser.add_argument("--log-level", type=str, default="INFO", help="Logging level.")
    args = parser.parse_args(argv)

    _configure_logging(args.log_level)

    try:
        config = SimulationConfig(
            duration_seconds=args.duration,
            events_per_second=args.rate,
            seed=args.seed,
            max_events=args.max_events,
            output_path=args.output,
            console_output=not args.no_console,
            flow_weights=dict(DEFAULT_FLOW_WEIGHTS),
            log_level=args.log_level,
        )
    except ValueError as exc:
        logger.error("Invalid simulation configuration: %s", exc)
        return 1

    simulator = EcommerceEventSimulator(config)

    def _handle_signal(signum, _frame) -> None:
        logger.info("Received signal %s; shutting down simulator gracefully...", signum)
        simulator.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    logger.info(
        "Starting simulation (duration=%.2fs, rate=%.2f ev/s, seed=%s, output=%s)",
        config.duration_seconds,
        config.events_per_second,
        config.seed,
        config.output_path,
    )
    summary = simulator.run()
    logger.info(
        "Simulation finished: total_events=%d, elapsed=%.2fs, stopped_early=%s",
        summary.total_events,
        summary.elapsed_seconds,
        summary.stopped_early,
    )
    print(f"\n=== SIMULATION SUMMARY ===")
    print(f"Total events : {summary.total_events}")
    print(f"Elapsed (s)  : {summary.elapsed_seconds:.2f}")
    print(f"By topic     : {summary.events_by_topic}")
    print(f"By type      : {summary.events_by_type}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
