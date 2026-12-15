"""CLI entrypoint for the CommercePulse Olist historical ingestion pipeline."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

from src.config.database import create_db_engine, load_configs, verify_connection
from src.ingestion.ddl_runner import apply_ddl
from src.ingestion.loader import TableIngestionSummary, load_dataset
from src.ingestion.transformers import get_ordered_table_specs

logger = logging.getLogger("commercepulse.ingestion")


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _format_summary(summaries: list[TableIngestionSummary], total_seconds: float) -> str:
    header = (
        f"{'Table':<28} | {'Source Rows':>11} | {'Processed':>10} | "
        f"{'Inserted':>10} | {'Skipped':>10} | {'Failed':>8} | {'Time(s)':>7}"
    )
    sep = "-" * len(header)
    lines = ["", "=== INGESTION SUMMARY ===", header, sep]

    tot_src = tot_proc = tot_ins = tot_skip = tot_fail = 0
    for s in summaries:
        lines.append(
            f"{s.table_name:<28} | {s.source_rows:>11,} | {s.processed:>10,} | "
            f"{s.inserted:>10,} | {s.skipped_duplicates:>10,} | {s.failed:>8,} | {s.duration_seconds:>7.2f}"
        )
        tot_src += s.source_rows
        tot_proc += s.processed
        tot_ins += s.inserted
        tot_skip += s.skipped_duplicates
        tot_fail += s.failed

    lines.append(sep)
    lines.append(
        f"{'TOTAL':<28} | {tot_src:>11,} | {tot_proc:>10,} | "
        f"{tot_ins:>10,} | {tot_skip:>10,} | {tot_fail:>8,} | {total_seconds:>7.2f}"
    )
    return "\n".join(lines)


def run_pipeline(env_file: Path | None = None, skip_ddl: bool = False) -> list[TableIngestionSummary]:
    """Execute DDL setup (optional) followed by ordered CSV ingestion for all Olist tables."""
    db_config, pipeline_config = load_configs(env_file=env_file)
    _configure_logging(pipeline_config.log_level)

    pipeline_start = time.perf_counter()
    logger.info("Starting CommercePulse Olist historical ingestion pipeline")
    logger.info("Data directory: %s | DDL directory: %s", pipeline_config.data_dir, pipeline_config.ddl_dir)

    engine = create_db_engine(db_config)
    try:
        verify_connection(engine)

        if not skip_ddl:
            apply_ddl(engine, pipeline_config.ddl_dir)
        else:
            logger.info("Skipping DDL execution (--skip-ddl)")

        summaries: list[TableIngestionSummary] = []
        for spec in get_ordered_table_specs():
            logger.info("Processing dataset for table '%s.%s'", db_config.schema, spec.table_name)
            dataset = spec.transformer(pipeline_config.data_dir)
            summary = load_dataset(
                engine=engine,
                schema=db_config.schema,
                dataset=dataset,
                chunk_size=pipeline_config.chunk_size,
            )
            summaries.append(summary)

        total_elapsed = time.perf_counter() - pipeline_start
        summary_report = _format_summary(summaries, total_elapsed)
        print(summary_report)
        logger.info("Ingestion pipeline finished in %.2fs", total_elapsed)
        return summaries
    finally:
        engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Load the Olist Brazilian E-Commerce CSV dataset into PostgreSQL idempotently."
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional path to a .env file (defaults to project root .env).",
    )
    parser.add_argument(
        "--skip-ddl",
        action="store_true",
        help="Skip running sql/ddl/*.sql scripts before loading data.",
    )
    args = parser.parse_args(argv)

    try:
        summaries = run_pipeline(env_file=args.env_file, skip_ddl=args.skip_ddl)
        has_failures = any(s.failed > 0 for s in summaries)
        return 1 if has_failures else 0
    except Exception as exc:
        logging.basicConfig(level=logging.ERROR, format="%(asctime)s | %(levelname)-8s | %(message)s")
        logger.exception("Pipeline aborted due to fatal error: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
