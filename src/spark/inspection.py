"""Reusable Spark DataFrame inspection and reporting utilities for Bronze ingestion."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class DatasetInspectionReport:
    """Summary metrics and sample rows produced by inspecting a Bronze DataFrame."""

    name: str
    row_count: int
    columns: list[tuple[str, str, bool]]
    null_counts: dict[str, int]
    duplicate_id_count: int | None
    sample_records: list[dict[str, Any]]


def inspect_dataframe(
    df: DataFrame,
    name: str,
    *,
    sample_rows: int = 3,
    id_col: str | None = None,
) -> DatasetInspectionReport:
    """Compute row count, schema fields, null counts, optional duplicate IDs, and sample rows."""
    columns = [(f.name, f.dataType.simpleString(), f.nullable) for f in df.schema.fields]

    if not df.columns:
        return DatasetInspectionReport(
            name=name,
            row_count=0,
            columns=columns,
            null_counts={},
            duplicate_id_count=0 if id_col else None,
            sample_records=[],
        )

    agg_exprs = [F.count(F.lit(1)).alias("__row_count")]
    for col_name in df.columns:
        agg_exprs.append(
            F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(f"__null_{col_name}")
        )
    if id_col and id_col in df.columns:
        agg_exprs.append(F.countDistinct(F.col(id_col)).alias("__distinct_ids"))

    stats_row = df.agg(*agg_exprs).collect()[0].asDict()
    row_count = int(stats_row["__row_count"] or 0)
    null_counts = {
        col_name: int(stats_row.get(f"__null_{col_name}") or 0)
        for col_name in df.columns
    }

    dup_ids: int | None = None
    if id_col and id_col in df.columns:
        distinct_ids = int(stats_row.get("__distinct_ids") or 0)
        dup_ids = max(0, row_count - distinct_ids)

    samples = [row.asDict(recursive=True) for row in df.limit(sample_rows).collect()]
    return DatasetInspectionReport(
        name=name,
        row_count=row_count,
        columns=columns,
        null_counts=null_counts,
        duplicate_id_count=dup_ids,
        sample_records=samples,
    )


def print_inspection_report(report: DatasetInspectionReport) -> None:
    """Print a concise summary of a `DatasetInspectionReport`."""
    non_zero_nulls = {k: v for k, v in report.null_counts.items() if v > 0}
    dup_info = (
        f" | duplicate_ids={report.duplicate_id_count:,}"
        if report.duplicate_id_count is not None
        else ""
    )
    print(
        f"[{report.name}] rows={report.row_count:,} | cols={len(report.columns)}"
        f"{dup_info} | nulls={non_zero_nulls or 'none'}"
    )
