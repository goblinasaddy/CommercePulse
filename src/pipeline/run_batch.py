"""CLI entrypoint for the CommercePulse M2 incremental batch pipeline."""

from __future__ import annotations

import argparse
import logging
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from src.config.database import create_db_engine, load_batch_configs, verify_connection
from src.pipeline.extractor import SourceTableSpec, extract_table, get_source_table_specs
from src.pipeline.metadata import MetadataStore
from src.pipeline.minio_client import MinIOClient
from src.pipeline.parquet_writer import write_bronze_parquet, write_quarantine_parquet
from src.pipeline.validator import validate_batch
from src.pipeline.watermark import compute_extraction_window, compute_next_watermark

logger = logging.getLogger("commercepulse.pipeline")


@dataclass(frozen=True)
class BatchTableResult:
    run_id: str
    source_table: str
    execution_mode: str
    status: str
    records_extracted: int
    records_written: int
    records_rejected: int
    partitions_written: int
    prev_watermark_ts: datetime | None
    curr_watermark_ts: datetime | None
    duration_seconds: float
    error_message: str | None = None


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_wm(ts: datetime | None) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ts else "None"


def _format_summary(results: list[BatchTableResult], total_seconds: float) -> str:
    header = (
        f"{'Table':<20} | {'Mode':<11} | {'Status':<7} | {'Extracted':>9} | "
        f"{'Written':>9} | {'Rejected':>8} | {'Parts':>5} | {'Prev WM':<19} | {'Curr WM':<19} | {'Time(s)':>7}"
    )
    sep = "-" * len(header)
    lines = ["", f"=== M2 BATCH PIPELINE SUMMARY (run_id={results[0].run_id if results else 'N/A'}) ===", header, sep]

    tot_ext = tot_writ = tot_rej = tot_parts = 0
    for r in results:
        lines.append(
            f"{r.source_table:<20} | {r.execution_mode:<11} | {r.status:<7} | "
            f"{r.records_extracted:>9,} | {r.records_written:>9,} | {r.records_rejected:>8,} | "
            f"{r.partitions_written:>5,} | {_format_wm(r.prev_watermark_ts):<19} | "
            f"{_format_wm(r.curr_watermark_ts):<19} | {r.duration_seconds:>7.2f}"
        )
        tot_ext += r.records_extracted
        tot_writ += r.records_written
        tot_rej += r.records_rejected
        tot_parts += r.partitions_written

    lines.append(sep)
    lines.append(
        f"{'TOTAL':<20} | {'-':<11} | {'-':<7} | {tot_ext:>9,} | "
        f"{tot_writ:>9,} | {tot_rej:>8,} | {tot_parts:>5,} | {'-':<19} | {'-':<19} | {total_seconds:>7.2f}"
    )
    return "\n".join(lines)


def _process_table(
    *,
    spec: SourceTableSpec,
    schema: str,
    run_id: str,
    engine,
    minio_client: MinIOClient,
    metadata_store: MetadataStore,
    lookback_days: int,
    max_retries: int,
    retry_delay_seconds: float,
    backfill_start: datetime | None,
    backfill_end: datetime | None,
    max_ts: datetime | None,
) -> BatchTableResult:
    started_at = datetime.now(timezone.utc)
    t0 = time.perf_counter()

    is_backfill_req = backfill_start is not None or backfill_end is not None
    if is_backfill_req and spec.extraction_strategy == "full_load":
        logger.info("Skipping full-load dimension '%s' during date-range backfill", spec.table_name)
        return BatchTableResult(
            run_id=run_id,
            source_table=spec.table_name,
            execution_mode="backfill",
            status="SKIPPED",
            records_extracted=0,
            records_written=0,
            records_rejected=0,
            partitions_written=0,
            prev_watermark_ts=None,
            curr_watermark_ts=None,
            duration_seconds=time.perf_counter() - t0,
        )

    prev_wm = metadata_store.get_watermark(spec.table_name)
    if spec.extraction_strategy == "incremental":
        window = compute_extraction_window(
            prev_wm,
            lookback_days=lookback_days,
            backfill_start=backfill_start,
            backfill_end=backfill_end,
            max_ts=max_ts,
        )
        exec_mode = "backfill" if window.is_backfill else "incremental"
    else:
        window = None
        exec_mode = "full_load"

    metadata_store.start_run(
        run_id=run_id,
        source_table=spec.table_name,
        execution_mode=exec_mode,
        started_at=started_at,
        prev_watermark=prev_wm,
        backfill_start=backfill_start,
        backfill_end=backfill_end,
    )

    extracted_cnt = written_cnt = rejected_cnt = 0
    try:
        raw_df = extract_table(
            engine,
            spec,
            schema,
            window,
            max_retries=max_retries,
            retry_delay_seconds=retry_delay_seconds,
        )
        extracted_cnt = len(raw_df)

        validation = validate_batch(spec.table_name, raw_df, spec.pk_columns)
        rejected_cnt = len(validation.rejected_df)
        if rejected_cnt > 0:
            write_quarantine_parquet(
                minio_client,
                table_name=spec.table_name,
                rejected_df=validation.rejected_df,
                run_id=run_id,
                ingested_at=started_at,
            )

        write_stats = write_bronze_parquet(
            minio_client,
            table_name=spec.table_name,
            df=validation.valid_df,
            pk_columns=spec.pk_columns,
            partition_ts_col=spec.ts_col,
            run_id=run_id,
            ingested_at=started_at,
            drop_cols=spec.drop_internal_cols,
        )
        written_cnt = write_stats.records_written

        if spec.extraction_strategy == "incremental":
            assert spec.ts_col is not None and spec.id_col is not None
            new_wm_ts, new_wm_id = compute_next_watermark(
                validation.valid_df,
                ts_col=spec.ts_col,
                id_col=spec.id_col,
                prev_watermark=prev_wm,
            )
        else:
            new_wm_ts, new_wm_id = None, None

        # Only advance watermarks on non-backfill runs after Bronze write succeeds
        if not is_backfill_req:
            metadata_store.upsert_watermark(
                table_name=spec.table_name,
                extraction_strategy=spec.extraction_strategy,
                watermark_ts=new_wm_ts,
                watermark_id=new_wm_id,
                run_id=run_id,
            )
            recorded_wm_ts, recorded_wm_id = new_wm_ts, new_wm_id
        else:
            recorded_wm_ts = prev_wm.watermark_ts if prev_wm else None
            recorded_wm_id = prev_wm.watermark_id if prev_wm else None

        completed_at = datetime.now(timezone.utc)
        metadata_store.complete_run(
            run_id=run_id,
            source_table=spec.table_name,
            completed_at=completed_at,
            records_extracted=extracted_cnt,
            records_written=written_cnt,
            records_rejected=rejected_cnt,
            curr_watermark_ts=recorded_wm_ts,
            curr_watermark_id=recorded_wm_id,
        )

        return BatchTableResult(
            run_id=run_id,
            source_table=spec.table_name,
            execution_mode=exec_mode,
            status="SUCCESS",
            records_extracted=extracted_cnt,
            records_written=written_cnt,
            records_rejected=rejected_cnt,
            partitions_written=write_stats.partitions_written,
            prev_watermark_ts=prev_wm.watermark_ts if prev_wm else None,
            curr_watermark_ts=recorded_wm_ts,
            duration_seconds=time.perf_counter() - t0,
        )
    except Exception as exc:
        logger.exception("Failed processing table '%s': %s", spec.table_name, exc)
        metadata_store.fail_run(
            run_id=run_id,
            source_table=spec.table_name,
            completed_at=datetime.now(timezone.utc),
            error_message=str(exc),
            records_extracted=extracted_cnt,
            records_written=written_cnt,
            records_rejected=rejected_cnt,
        )
        return BatchTableResult(
            run_id=run_id,
            source_table=spec.table_name,
            execution_mode=exec_mode,
            status="FAILED",
            records_extracted=extracted_cnt,
            records_written=written_cnt,
            records_rejected=rejected_cnt,
            partitions_written=0,
            prev_watermark_ts=prev_wm.watermark_ts if prev_wm else None,
            curr_watermark_ts=prev_wm.watermark_ts if prev_wm else None,
            duration_seconds=time.perf_counter() - t0,
            error_message=str(exc),
        )


def run_batch_pipeline(
    *,
    env_file: Path | None = None,
    tables: list[str] | None = None,
    lookback_days: int | None = None,
    backfill_start: datetime | None = None,
    backfill_end: datetime | None = None,
    max_ts: datetime | None = None,
) -> list[BatchTableResult]:
    """Run incremental/full-load/backfill extraction from PostgreSQL to MinIO Bronze."""
    db_config, minio_config, batch_config = load_batch_configs(env_file=env_file)
    _configure_logging(batch_config.log_level)

    effective_lookback = batch_config.lookback_days if lookback_days is None else lookback_days
    run_id = str(uuid.uuid4())
    t_start = time.perf_counter()

    specs = get_source_table_specs()
    if tables:
        requested = set(tables)
        known = {s.table_name for s in specs}
        unknown = requested - known
        if unknown:
            raise ValueError(f"Unknown source table(s): {sorted(unknown)}")
        specs = [s for s in specs if s.table_name in requested]

    engine = create_db_engine(db_config)
    try:
        verify_connection(engine)
        metadata_store = MetadataStore(
            engine,
            batch_config.metadata_ddl_path,
            max_retries=batch_config.max_retries,
            retry_delay_seconds=batch_config.retry_delay_seconds,
        )
        metadata_store.ensure_metadata_tables()

        minio_client = MinIOClient(
            minio_config,
            max_retries=batch_config.max_retries,
            retry_delay_seconds=batch_config.retry_delay_seconds,
        )
        minio_client.ensure_bucket_exists()

        results: list[BatchTableResult] = []
        for spec in specs:
            res = _process_table(
                spec=spec,
                schema=db_config.schema,
                run_id=run_id,
                engine=engine,
                minio_client=minio_client,
                metadata_store=metadata_store,
                lookback_days=effective_lookback,
                max_retries=batch_config.max_retries,
                retry_delay_seconds=batch_config.retry_delay_seconds,
                backfill_start=backfill_start,
                backfill_end=backfill_end,
                max_ts=max_ts,
            )
            results.append(res)

        total_elapsed = time.perf_counter() - t_start
        print(_format_summary(results, total_elapsed))
        return results
    finally:
        engine.dispose()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="CommercePulse M2 incremental PostgreSQL -> MinIO Bronze Parquet pipeline."
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional .env file path.")
    parser.add_argument("--tables", nargs="*", default=None, help="Subset of table names to run.")
    parser.add_argument("--lookback-days", type=int, default=None, help="Override lookback days.")
    parser.add_argument("--backfill-start", type=str, default=None, help="ISO-8601 backfill start timestamp.")
    parser.add_argument("--backfill-end", type=str, default=None, help="ISO-8601 backfill end timestamp.")
    parser.add_argument("--max-ts", type=str, default=None, help="Optional upper timestamp bound (ISO-8601).")
    args = parser.parse_args(argv)

    try:
        results = run_batch_pipeline(
            env_file=args.env_file,
            tables=args.tables,
            lookback_days=args.lookback_days,
            backfill_start=_parse_iso_utc(args.backfill_start),
            backfill_end=_parse_iso_utc(args.backfill_end),
            max_ts=_parse_iso_utc(args.max_ts),
        )
        return 1 if any(r.status == "FAILED" for r in results) else 0
    except Exception as exc:
        logging.basicConfig(level=logging.ERROR, format="%(asctime)s | %(levelname)-8s | %(message)s")
        logger.exception("M2 batch pipeline aborted: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
