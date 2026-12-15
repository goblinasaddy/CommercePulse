"""Configurable Silver Parquet writer (M4.3, prior to M4.4 Delta Lake)."""

from __future__ import annotations

from pyspark.sql import DataFrame


class SilverParquetWriter:
    """Writes transformed Silver DataFrames as Snappy Parquet to configurable paths."""

    def __init__(
        self,
        *,
        base_uri: str,
        silver_prefix: str = "silver",
    ) -> None:
        self.base_uri = base_uri.rstrip("/")
        self.silver_prefix = silver_prefix.strip("/")

    def table_path(self, name: str, *, is_streaming: bool = False) -> str:
        sub = f"streaming/{name}" if is_streaming else name
        return f"{self.base_uri}/{self.silver_prefix}/{sub}"

    def write(
        self,
        df: DataFrame,
        name: str,
        *,
        is_streaming: bool = False,
        partition_by: tuple[str, ...] = (),
        mode: str = "overwrite",
    ) -> str:
        target = self.table_path(name, is_streaming=is_streaming)
        writer = df.write.mode(mode).option("compression", "snappy")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.parquet(target)
        return target
