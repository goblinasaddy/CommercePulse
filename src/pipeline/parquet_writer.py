"""Idempotent, partitioned Parquet writer for MinIO Bronze and Quarantine layers."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd

from src.pipeline.minio_client import MinIOClient

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WriteStats:
    """Counts and storage metrics produced by writing a batch to MinIO."""

    records_written: int
    partitions_written: int
    bytes_written: int
    quarantine_key: str | None


def _attach_ingestion_metadata(
    df: pd.DataFrame,
    *,
    source_table: str,
    run_id: str,
    ingested_at: datetime,
) -> pd.DataFrame:
    out = df.copy()
    out["_ingested_at"] = ingested_at
    out["_source_table"] = source_table
    out["_pipeline_run_id"] = run_id
    return out


def write_quarantine_parquet(
    minio_client: MinIOClient,
    *,
    table_name: str,
    rejected_df: pd.DataFrame,
    run_id: str,
    ingested_at: datetime,
) -> str | None:
    """Write rejected rows to the MinIO quarantine prefix with rejection reasons."""
    if rejected_df.empty:
        return None

    enriched = _attach_ingestion_metadata(
        rejected_df,
        source_table=f"olist.{table_name}",
        run_id=run_id,
        ingested_at=ingested_at,
    )
    run_date = ingested_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
    key = f"quarantine/olist/{table_name}/run_date={run_date}/run_id={run_id}/rejected.parquet"
    minio_client.write_parquet(key, enriched)
    logger.warning(
        "Quarantined %d invalid record(s) for olist.%s to %s",
        len(enriched),
        table_name,
        key,
    )
    return key


def write_bronze_parquet(
    minio_client: MinIOClient,
    *,
    table_name: str,
    df: pd.DataFrame,
    pk_columns: tuple[str, ...],
    partition_ts_col: str | None,
    run_id: str,
    ingested_at: datetime,
    drop_cols: tuple[str, ...] = (),
) -> WriteStats:
    """Write a validated DataFrame into date-partitioned Bronze Parquet files idempotently.

    If a target partition already exists in MinIO (for example during overlapping lookback
    windows, retries, or backfill reruns), existing records are merged with new records and
    deduplicated by `pk_columns` keeping the newest `_ingested_at`.
    """
    if df.empty:
        return WriteStats(
            records_written=0,
            partitions_written=0,
            bytes_written=0,
            quarantine_key=None,
        )

    work_df = df.copy()
    if partition_ts_col is not None:
        part_dates = pd.to_datetime(work_df[partition_ts_col], utc=True).dt.strftime("%Y-%m-%d")
        partition_mode = "event_date"
    else:
        ingest_date_str = ingested_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
        part_dates = pd.Series([ingest_date_str] * len(work_df), index=work_df.index)
        partition_mode = "ingestion_date"

    for col in drop_cols:
        if col in work_df.columns:
            work_df = work_df.drop(columns=[col])

    work_df = _attach_ingestion_metadata(
        work_df,
        source_table=f"olist.{table_name}",
        run_id=run_id,
        ingested_at=ingested_at,
    )
    work_df["_partition_date"] = part_dates

    total_written = 0
    partitions_written = 0
    total_bytes = 0

    for part_date, group_df in work_df.groupby("_partition_date", sort=True):
        batch_part = group_df.drop(columns=["_partition_date"]).reset_index(drop=True)
        if partition_mode == "event_date":
            year, month, day = str(part_date).split("-")
            key = f"bronze/olist/{table_name}/year={year}/month={month}/day={day}/data.parquet"
        else:
            key = f"bronze/olist/{table_name}/ingestion_date={part_date}/data.parquet"

        existing_df = minio_client.read_parquet_if_exists(key)
        if existing_df is not None and not existing_df.empty:
            combined = pd.concat([existing_df, batch_part], ignore_index=True)
            combined = combined.sort_values("_ingested_at", kind="mergesort")
            combined = combined.drop_duplicates(subset=list(pk_columns), keep="last").reset_index(
                drop=True
            )
        else:
            combined = batch_part.drop_duplicates(subset=list(pk_columns), keep="last").reset_index(
                drop=True
            )

        nbytes = minio_client.write_parquet(key, combined)
        total_written += len(batch_part)
        partitions_written += 1
        total_bytes += nbytes

    return WriteStats(
        records_written=total_written,
        partitions_written=partitions_written,
        bytes_written=total_bytes,
        quarantine_key=None,
    )
