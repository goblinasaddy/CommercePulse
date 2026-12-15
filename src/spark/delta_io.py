"""Reusable Delta Lake reader, writer, merge, and time-travel utilities."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


class DeltaStorageClient:
    """Manages ACID Delta Lake tables across local MinIO (s3a://) and GCP (gs://)."""

    def __init__(self, spark: SparkSession, *, base_uri: str) -> None:
        self.spark = spark
        self.base_uri = base_uri.rstrip("/")

    def path_for(self, relative_path: str) -> str:
        return f"{self.base_uri}/{relative_path.lstrip('/')}"

    def table_exists(self, path: str) -> bool:
        return DeltaTable.isDeltaTable(self.spark, path)

    def write(
        self,
        df: DataFrame,
        path: str,
        *,
        mode: str = "append",
        partition_by: tuple[str, ...] = (),
        merge_schema: bool = False,
        allow_full_overwrite: bool = False,
        replace_where: str | None = None,
    ) -> None:
        """Write a DataFrame to Delta Lake with overwrite-safety and schema enforcement."""
        if mode == "overwrite" and self.table_exists(path) and replace_where is None and not allow_full_overwrite:
            raise ValueError(
                f"Refusing to blindly overwrite existing Delta table at '{path}'. "
                "Use mode='append', merge(), replace_where=..., or allow_full_overwrite=True."
            )

        writer = df.write.format("delta").mode(mode)
        if merge_schema:
            writer = writer.option("mergeSchema", "true")
        if replace_where is not None:
            writer = writer.option("replaceWhere", replace_where)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)

    def merge(
        self,
        df: DataFrame,
        path: str,
        *,
        merge_keys: tuple[str, ...],
        partition_by: tuple[str, ...] = (),
        merge_schema: bool = False,
    ) -> None:
        """ACID upsert (MERGE) by `merge_keys`; creates Delta table if absent."""
        if not self.table_exists(path):
            self.write(
                df,
                path,
                mode="overwrite",
                partition_by=partition_by,
                merge_schema=merge_schema,
                allow_full_overwrite=True,
            )
            return

        if merge_schema:
            self.spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
        else:
            self.spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")

        condition = " AND ".join(f"target.{k} = source.{k}" for k in merge_keys)
        delta_tbl = DeltaTable.forPath(self.spark, path)
        (
            delta_tbl.alias("target")
            .merge(df.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def read(
        self,
        path: str,
        *,
        version: int | None = None,
        timestamp: str | None = None,
    ) -> DataFrame:
        """Read a Delta table, optionally time-traveling by `version` or `timestamp`."""
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", version)
        elif timestamp is not None:
            reader = reader.option("timestampAsOf", timestamp)
        return reader.load(path)

    def history(self, path: str, *, limit: int = 20) -> DataFrame:
        """Return Delta transaction log history for `path`."""
        return DeltaTable.forPath(self.spark, path).history(limit)
