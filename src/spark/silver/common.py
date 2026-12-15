"""Shared PySpark cleaning, standardization, and deduplication utilities for Silver."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def clean_string(col_expr: Column, *, lowercase: bool = False) -> Column:
    """Trim surrounding whitespace, collapse internal runs, and map empty strings to NULL."""
    collapsed = F.trim(F.regexp_replace(col_expr, r"\s+", " "))
    if lowercase:
        collapsed = F.lower(collapsed)
    return F.when(collapsed == "", F.lit(None).cast("string")).otherwise(collapsed)


def normalize_zip_prefix(col_expr: Column) -> Column:
    """Left-pad Brazilian 5-digit CEP prefixes to 5 chars; return NULL if non-5-digit."""
    padded = F.lpad(F.trim(col_expr), 5, "0")
    return F.when(padded.rlike(r"^[0-9]{5}$"), padded).otherwise(F.lit(None).cast("string"))


def normalize_state(col_expr: Column) -> Column:
    """Uppercase 2-letter Brazilian UF code; return NULL if invalid."""
    upper = F.upper(F.trim(col_expr))
    return F.when(upper.rlike(r"^[A-Z]{2}$"), upper).otherwise(F.lit(None).cast("string"))


def deduplicate_by_key(
    df: DataFrame,
    key_cols: tuple[str, ...],
    order_cols: tuple[Column, ...],
) -> DataFrame:
    """Keep the latest record per `key_cols` ordered descending by `order_cols`."""
    win = Window.partitionBy(*[F.col(k) for k in key_cols]).orderBy(
        *[c.desc_nulls_last() for c in order_cols]
    )
    return (
        df.withColumn("__rn", F.row_number().over(win))
        .filter(F.col("__rn") == 1)
        .drop("__rn")
    )


def attach_silver_metadata(df: DataFrame, source_system: str) -> DataFrame:
    """Attach standard Silver audit columns."""
    return df.withColumn("_silver_processed_at", F.current_timestamp()).withColumn(
        "_source_system", F.lit(source_system)
    )
