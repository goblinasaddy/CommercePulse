"""PostgreSQL incremental and full-load extractors for Olist tables."""

from __future__ import annotations

import logging
from dataclasses import dataclass

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.pipeline.retry import execute_with_retry
from src.pipeline.watermark import ExtractionWindow

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SourceTableSpec:
    """Defines extraction strategy, primary keys, and watermark keys for one Olist table."""

    table_name: str
    extraction_strategy: str  # 'incremental' | 'full_load'
    pk_columns: tuple[str, ...]
    ts_col: str | None = None
    id_col: str | None = None
    join_orders: bool = False
    drop_internal_cols: tuple[str, ...] = ()


def get_source_table_specs() -> list[SourceTableSpec]:
    """Return all 9 Olist tables with their extraction strategies."""
    return [
        # Dimension / reference tables without modification timestamps -> full-load
        SourceTableSpec("product_categories", "full_load", ("category_name",)),
        SourceTableSpec("geolocation", "full_load", ("zip_code_prefix",)),
        SourceTableSpec("customers", "full_load", ("customer_id",)),
        SourceTableSpec("sellers", "full_load", ("seller_id",)),
        SourceTableSpec("products", "full_load", ("product_id",)),
        # Orders and dependent order tables -> watermarked incremental via order_purchase_timestamp
        SourceTableSpec(
            table_name="orders",
            extraction_strategy="incremental",
            pk_columns=("order_id",),
            ts_col="order_purchase_timestamp",
            id_col="order_id",
            join_orders=False,
        ),
        SourceTableSpec(
            table_name="order_items",
            extraction_strategy="incremental",
            pk_columns=("order_id", "order_item_id"),
            ts_col="_order_purchase_timestamp",
            id_col="order_id",
            join_orders=True,
            drop_internal_cols=("_order_purchase_timestamp",),
        ),
        SourceTableSpec(
            table_name="order_payments",
            extraction_strategy="incremental",
            pk_columns=("order_id", "payment_sequential"),
            ts_col="_order_purchase_timestamp",
            id_col="order_id",
            join_orders=True,
            drop_internal_cols=("_order_purchase_timestamp",),
        ),
        SourceTableSpec(
            table_name="order_reviews",
            extraction_strategy="incremental",
            pk_columns=("review_id", "order_id"),
            ts_col="_order_purchase_timestamp",
            id_col="order_id",
            join_orders=True,
            drop_internal_cols=("_order_purchase_timestamp",),
        ),
    ]


def build_extraction_query(
    spec: SourceTableSpec,
    schema: str,
    window: ExtractionWindow | None = None,
) -> tuple[str, dict[str, object]]:
    """Build parameterized SQL query for full-load or windowed incremental extraction."""
    if spec.extraction_strategy == "full_load":
        return f"SELECT * FROM {schema}.{spec.table_name}", {}

    assert window is not None
    params: dict[str, object] = {}
    clauses: list[str] = []
    ts_expr = "o.order_purchase_timestamp" if spec.join_orders else "order_purchase_timestamp"
    id_expr = "o.order_id" if spec.join_orders else "order_id"

    if window.window_start_ts is not None:
        params["start_ts"] = window.window_start_ts
        if window.use_tie_breaker and window.window_start_id is not None:
            params["start_id"] = window.window_start_id
            clauses.append(
                f"(({ts_expr} > :start_ts) OR ({ts_expr} = :start_ts AND {id_expr} > :start_id))"
            )
        else:
            clauses.append(f"({ts_expr} >= :start_ts)")

    if window.window_end_ts is not None:
        params["end_ts"] = window.window_end_ts
        clauses.append(f"({ts_expr} <= :end_ts)")

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    if spec.join_orders:
        sql = f"""
            SELECT c.*, o.order_purchase_timestamp AS _order_purchase_timestamp
            FROM {schema}.{spec.table_name} c
            INNER JOIN {schema}.orders o ON c.order_id = o.order_id
            {where_sql}
            ORDER BY o.order_purchase_timestamp ASC, o.order_id ASC
        """
    else:
        sql = f"""
            SELECT *
            FROM {schema}.{spec.table_name}
            {where_sql}
            ORDER BY order_purchase_timestamp ASC, order_id ASC
        """
    return sql, params


def extract_table(
    engine: Engine,
    spec: SourceTableSpec,
    schema: str,
    window: ExtractionWindow | None = None,
    *,
    max_retries: int = 3,
    retry_delay_seconds: float = 2.0,
) -> pd.DataFrame:
    """Execute parameterized extraction query against PostgreSQL with retry protection."""
    sql, params = build_extraction_query(spec, schema, window)

    def _run_query() -> pd.DataFrame:
        with engine.connect() as conn:
            return pd.read_sql_query(text(sql), conn, params=params)

    df = execute_with_retry(
        _run_query,
        operation_name=f"extract({schema}.{spec.table_name})",
        max_retries=max_retries,
        base_delay_seconds=retry_delay_seconds,
    )
    logger.info("Extracted %d row(s) from %s.%s", len(df), schema, spec.table_name)
    return df
