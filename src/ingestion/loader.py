"""Idempotent PostgreSQL bulk loader with savepoint row-level error isolation."""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

import pandas as pd
from psycopg2.extras import execute_values
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from src.ingestion.transformers import TransformedDataset

logger = logging.getLogger(__name__)

_IDENT_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class TableIngestionSummary:
    """Per-table ingestion counts and duration."""

    table_name: str
    source_rows: int
    processed: int
    inserted: int
    skipped_duplicates: int
    failed: int
    duration_seconds: float


def _validate_identifier(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"Unsafe SQL identifier: '{name}'")
    return name


def _df_to_python_records(df: pd.DataFrame) -> list[tuple[object, ...]]:
    """Convert a Pandas DataFrame into native Python tuples compatible with psycopg2."""
    converted_cols: list[list[object]] = []
    for col in df.columns:
        series = df[col]
        if isinstance(series.dtype, pd.DatetimeTZDtype) or pd.api.types.is_datetime64_any_dtype(
            series
        ):
            # Preserve exact timezone-aware Python datetime objects and map NaT -> None
            vals = [None if pd.isna(v) else v.to_pydatetime() for v in series]
        elif pd.api.types.is_integer_dtype(series):
            vals = [None if pd.isna(v) else int(v) for v in series]
        elif pd.api.types.is_float_dtype(series):
            vals = [None if pd.isna(v) else float(v) for v in series]
        else:
            vals = [None if pd.isna(v) else v for v in series]
        converted_cols.append(vals)

    return list(zip(*converted_cols))


def _insert_rows_individually(
    conn: Connection,
    qualified_table: str,
    cols_sql: str,
    pk_sql: str,
    records: list[tuple[object, ...]],
    pk_indices: list[int],
) -> tuple[int, int, int]:
    """Fallback row-by-row load inside savepoints to isolate malformed or constraint-violating rows."""
    inserted = 0
    skipped = 0
    failed = 0
    placeholders = ", ".join(["%s"] * (cols_sql.count(",") + 1))
    sql = (
        f"INSERT INTO {qualified_table} ({cols_sql}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT ({pk_sql}) DO NOTHING"
    )

    for row in records:
        try:
            with conn.begin_nested():
                raw_cur = conn.connection.cursor()
                raw_cur.execute(sql, row)
                if raw_cur.rowcount == 1:
                    inserted += 1
                else:
                    skipped += 1
        except Exception as exc:
            failed += 1
            pk_vals = tuple(row[i] for i in pk_indices)
            logger.error(
                "Row failed for %s (pk=%s): %s",
                qualified_table,
                pk_vals,
                str(exc).splitlines()[0],
            )

    return inserted, skipped, failed


def load_dataset(
    engine: Engine,
    schema: str,
    dataset: TransformedDataset,
    chunk_size: int = 10_000,
) -> TableIngestionSummary:
    """Idempotently load a TransformedDataset into PostgreSQL using a TEMP staging table."""
    import time

    start = time.perf_counter()
    safe_schema = _validate_identifier(schema)
    safe_table = _validate_identifier(dataset.table_name)
    qualified_table = f"{safe_schema}.{safe_table}"

    df = dataset.dataframe
    columns = [_validate_identifier(c) for c in df.columns]
    pk_cols = [_validate_identifier(c) for c in dataset.pk_columns]
    cols_sql = ", ".join(columns)
    pk_sql = ", ".join(pk_cols)
    pk_indices = [columns.index(c) for c in pk_cols]
    stage_table = f"_stage_{safe_table}"

    processed = len(df)
    inserted = 0
    skipped = 0
    failed = dataset.transform_failed_rows

    if processed == 0:
        logger.warning("No valid rows to load for %s", qualified_table)
        return TableIngestionSummary(
            table_name=qualified_table,
            source_rows=dataset.source_rows,
            processed=dataset.source_rows,
            inserted=0,
            skipped_duplicates=0,
            failed=failed,
            duration_seconds=time.perf_counter() - start,
        )

    with engine.begin() as conn:
        raw_cur = conn.connection.cursor()
        raw_cur.execute(
            f"CREATE TEMP TABLE {stage_table} (LIKE {qualified_table}) ON COMMIT DROP"
        )

        for offset in range(0, processed, chunk_size):
            chunk_df = df.iloc[offset : offset + chunk_size]
            records = _df_to_python_records(chunk_df)

            try:
                with conn.begin_nested():
                    raw_cur = conn.connection.cursor()
                    raw_cur.execute(f"TRUNCATE TABLE {stage_table}")
                    execute_values(
                        raw_cur,
                        f"INSERT INTO {stage_table} ({cols_sql}) VALUES %s",
                        records,
                        page_size=min(2_000, len(records)),
                    )
                    raw_cur.execute(
                        f"INSERT INTO {qualified_table} ({cols_sql}) "
                        f"SELECT {cols_sql} FROM {stage_table} "
                        f"ON CONFLICT ({pk_sql}) DO NOTHING"
                    )
                    chunk_inserted = max(raw_cur.rowcount, 0)
                    inserted += chunk_inserted
                    skipped += len(records) - chunk_inserted
            except (SQLAlchemyError, Exception) as exc:
                logger.warning(
                    "Batch insert failed for %s rows [%d:%d] (%s); falling back to row-level isolation",
                    qualified_table,
                    offset,
                    offset + len(records),
                    str(exc).splitlines()[0],
                )
                row_ins, row_skip, row_fail = _insert_rows_individually(
                    conn=conn,
                    qualified_table=qualified_table,
                    cols_sql=cols_sql,
                    pk_sql=pk_sql,
                    records=records,
                    pk_indices=pk_indices,
                )
                inserted += row_ins
                skipped += row_skip
                failed += row_fail

    elapsed = time.perf_counter() - start
    total_processed = processed + dataset.transform_failed_rows
    logger.info(
        "Loaded %-28s | source=%7d | processed=%7d | inserted=%7d | skipped=%7d | failed=%4d | %.2fs",
        qualified_table,
        dataset.source_rows,
        total_processed,
        inserted,
        skipped,
        failed,
        elapsed,
    )

    return TableIngestionSummary(
        table_name=qualified_table,
        source_rows=dataset.source_rows,
        processed=total_processed,
        inserted=inserted,
        skipped_duplicates=skipped,
        failed=failed,
        duration_seconds=elapsed,
    )
