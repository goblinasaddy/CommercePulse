"""Modular PySpark Bronze readers for historical Olist and streaming event Parquet."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, NullType, StringType, StructField, StructType
from pyspark.sql.utils import AnalysisException

from src.spark.bronze_schemas import (
    BATCH_NANOS_TIMESTAMP_COLS,
    BATCH_TABLE_SCHEMAS,
    STREAMING_DOMAINS,
    STREAMING_ENVELOPE_SCHEMA,
    STREAMING_NANOS_TIMESTAMP_COLS,
)


class BronzeIngestionError(RuntimeError):
    """Raised when a Bronze dataset cannot be located or read."""


class BronzeSchemaError(ValueError):
    """Raised when a Bronze dataset is missing required columns or has incompatible types."""


def _is_missing_path_error(exc: Exception) -> bool:
    msg = str(exc)
    return "PATH_NOT_FOUND" in msg or "Path does not exist" in msg or "No such file or directory" in msg


def _build_parquet_read_schema(
    expected_schema: StructType,
    nanos_ts_cols: tuple[str, ...],
) -> StructType:
    """Build explicit Parquet read schema (substituting LongType for nanosecond timestamps)."""
    fields = []
    for f in expected_schema.fields:
        if f.name in nanos_ts_cols:
            fields.append(StructField(f.name, LongType(), f.nullable))
        else:
            fields.append(StructField(f.name, f.dataType, f.nullable))
    return StructType(fields)


def _normalize_to_schema(
    df: DataFrame,
    expected_schema: StructType,
    nanos_ts_cols: tuple[str, ...],
    dataset_label: str,
) -> DataFrame:
    """Validate required columns, normalize nanosecond timestamps, and preserve extra columns."""
    actual_fields = {f.name: f.dataType for f in df.schema.fields}
    expected_names = {f.name for f in expected_schema.fields}

    missing_required = [
        f.name for f in expected_schema.fields if not f.nullable and f.name not in actual_fields
    ]
    if missing_required:
        raise BronzeSchemaError(
            f"Dataset '{dataset_label}' is missing required column(s): {missing_required}"
        )

    out = df
    for field in expected_schema.fields:
        col_name = field.name
        if col_name not in actual_fields:
            # Optional column absent in source -> add typed NULL safely
            out = out.withColumn(col_name, F.lit(None).cast(field.dataType))
            continue

        actual_type = actual_fields[col_name]
        if isinstance(actual_type, NullType):
            out = out.withColumn(col_name, F.lit(None).cast(field.dataType))
        elif col_name in nanos_ts_cols and isinstance(actual_type, LongType):
            out = out.withColumn(
                col_name,
                F.timestamp_micros((F.col(col_name) / F.lit(1000)).cast("long")),
            )
        elif actual_type != field.dataType:
            # Preserve exact data via explicit cast only when types are compatible
            out = out.withColumn(col_name, F.col(col_name).cast(field.dataType))

    # Preserve expected column order first, followed by any extra columns without dropping them
    extra_cols = [c for c in out.columns if c not in expected_names]
    ordered_cols = [f.name for f in expected_schema.fields] + extra_cols
    return out.select(*ordered_cols)


class BronzeReader:
    """Reads historical batch and streaming Bronze Parquet datasets from MinIO (or custom paths)."""

    def __init__(
        self,
        spark: SparkSession,
        *,
        bucket: str = "commercepulse-bronze",
        batch_prefix: str = "bronze/olist",
        streaming_prefix: str = "bronze/streaming",
        table_paths: dict[str, str] | None = None,
        storage_scheme: str = "s3a",
    ) -> None:
        self.spark = spark
        self.bucket = bucket
        self.batch_prefix = batch_prefix.strip("/")
        self.streaming_prefix = streaming_prefix.strip("/")
        self.table_paths = table_paths or {}
        self.storage_scheme = storage_scheme.rstrip(":/")

    def _resolve_batch_path(self, table_name: str, path_override: str | None = None) -> str:
        if path_override:
            return path_override
        if table_name in self.table_paths:
            return self.table_paths[table_name]
        return f"{self.storage_scheme}://{self.bucket}/{self.batch_prefix}/{table_name}/"

    def _resolve_streaming_path(self, domain: str, path_override: str | None = None) -> str:
        if path_override:
            return path_override
        key = f"streaming.{domain}"
        if key in self.table_paths:
            return self.table_paths[key]
        return f"{self.storage_scheme}://{self.bucket}/{self.streaming_prefix}/{domain}/"

    def _read_parquet_safe(
        self,
        path: str,
        label: str,
        *,
        read_schema: StructType | None = None,
    ) -> DataFrame:
        try:
            reader = self.spark.read.option("recursiveFileLookup", "true")
            if read_schema is not None:
                return reader.schema(read_schema).parquet(path)
            return reader.parquet(path)
        except AnalysisException as exc:
            if _is_missing_path_error(exc):
                raise BronzeIngestionError(
                    f"Bronze dataset '{label}' not found at path '{path}'."
                ) from exc
            raise BronzeIngestionError(
                f"Failed to read Bronze dataset '{label}' from '{path}': {exc}"
            ) from exc

    def read_batch_table(
        self,
        table_name: str,
        *,
        path_override: str | None = None,
        enforce_read_schema: bool = True,
    ) -> DataFrame:
        """Read and schema-normalize a single historical Olist Bronze table."""
        if table_name not in BATCH_TABLE_SCHEMAS:
            raise ValueError(
                f"Unknown Olist Bronze table '{table_name}'. "
                f"Supported: {sorted(BATCH_TABLE_SCHEMAS.keys())}"
            )
        path = self._resolve_batch_path(table_name, path_override=path_override)
        expected = BATCH_TABLE_SCHEMAS[table_name]
        nanos_cols = BATCH_NANOS_TIMESTAMP_COLS.get(table_name, ())
        read_schema = _build_parquet_read_schema(expected, nanos_cols) if enforce_read_schema else None
        raw_df = self._read_parquet_safe(path, f"olist.{table_name}", read_schema=read_schema)
        return _normalize_to_schema(raw_df, expected, nanos_cols, f"olist.{table_name}")

    def read_batch_tables(
        self,
        table_names: list[str] | None = None,
    ) -> dict[str, DataFrame]:
        """Read one, several, or all 9 historical Olist Bronze tables."""
        targets = table_names if table_names is not None else list(BATCH_TABLE_SCHEMAS.keys())
        return {name: self.read_batch_table(name) for name in targets}

    def read_streaming_domain(
        self,
        domain: str,
        *,
        path_override: str | None = None,
        parse_payload: bool = False,
        enforce_read_schema: bool = True,
    ) -> DataFrame:
        """Read a single streaming Bronze domain, preserving envelope, Kafka metadata, and payload."""
        if domain not in STREAMING_DOMAINS:
            raise ValueError(
                f"Unknown streaming domain '{domain}'. Supported: {STREAMING_DOMAINS}"
            )
        path = self._resolve_streaming_path(domain, path_override=path_override)
        read_schema = (
            _build_parquet_read_schema(STREAMING_ENVELOPE_SCHEMA, STREAMING_NANOS_TIMESTAMP_COLS)
            if enforce_read_schema
            else None
        )
        raw_df = self._read_parquet_safe(path, f"streaming.{domain}", read_schema=read_schema)
        norm_df = _normalize_to_schema(
            raw_df,
            STREAMING_ENVELOPE_SCHEMA,
            STREAMING_NANOS_TIMESTAMP_COLS,
            f"streaming.{domain}",
        )
        if parse_payload:
            # Parse JSON `data` string into a map<string, string> so nested keys are directly accessible
            norm_df = norm_df.withColumn(
                "payload_map",
                F.from_json(F.col("data"), MapType(StringType(), StringType())),
            )
        return norm_df

    def read_streaming_domains(
        self,
        domains: list[str] | None = None,
        *,
        parse_payload: bool = False,
    ) -> dict[str, DataFrame]:
        """Read one, several, or all 4 streaming Bronze domains."""
        targets = domains if domains is not None else list(STREAMING_DOMAINS)
        return {
            domain: self.read_streaming_domain(domain, parse_payload=parse_payload)
            for domain in targets
        }
