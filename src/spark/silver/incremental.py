"""M4.6 Incremental Silver Processing with Delta MERGE and run/file metadata."""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from src.spark.bronze_reader import BronzeReader
from src.spark.delta_io import DeltaStorageClient
from src.spark.quality import (
    DEFAULT_BATCH_QUALITY_RULES,
    DEFAULT_STREAMING_QUALITY_RULES,
    DataQualityEngine,
)
from src.spark.silver.batch_transforms import BATCH_TRANSFORMERS
from src.spark.silver.streaming_transforms import STREAMING_TRANSFORMERS

logger = logging.getLogger(__name__)

BATCH_MERGE_KEYS: dict[str, tuple[str, ...]] = {
    "customers": ("customer_id",),
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
    "order_reviews": ("review_id", "order_id"),
    "products": ("product_id",),
    "sellers": ("seller_id",),
    "geolocation": ("zip_code_prefix",),
    "product_categories": ("category_name",),
}

STREAMING_MERGE_KEYS: dict[str, tuple[str, ...]] = {
    "orders": ("event_id",),
    "payments": ("event_id",),
    "inventory": ("event_id",),
    "customer_events": ("event_id",),
}

PROCESSED_FILES_SCHEMA = StructType(
    [
        StructField("dataset_name", StringType(), False),
        StructField("file_path", StringType(), False),
        StructField("file_size", LongType(), False),
        StructField("modification_time", LongType(), False),
        StructField("run_id", StringType(), False),
        StructField("processed_at", TimestampType(), False),
    ]
)

PIPELINE_RUNS_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("dataset_name", StringType(), False),
        StructField("mode", StringType(), False),
        StructField("source_files_count", LongType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("completed_at", TimestampType(), False),
        StructField("records_read", LongType(), False),
        StructField("records_written", LongType(), False),
        StructField("records_rejected", LongType(), False),
        StructField("status", StringType(), False),
        StructField("error_message", StringType(), True),
    ]
)


@dataclass(frozen=True)
class BronzeFileInfo:
    file_path: str
    file_size: int
    modification_time: int


@dataclass(frozen=True)
class IncrementalRunResult:
    run_id: str
    dataset_name: str
    mode: str
    files_discovered: int
    files_processed: int
    records_read: int
    records_written: int
    records_rejected: int
    status: str
    target_path: str
    error_message: str | None = None


class IncrementalSilverProcessor:
    """Processes only newly arrived Bronze Parquet files into Silver Delta tables."""

    def __init__(
        self,
        spark: SparkSession,
        *,
        bronze_reader: BronzeReader,
        delta_client: DeltaStorageClient,
        silver_base_path: str,
        quality_engine: DataQualityEngine | None = None,
    ) -> None:
        self.spark = spark
        self.bronze_reader = bronze_reader
        self.delta_client = delta_client
        self.silver_base_path = silver_base_path.rstrip("/")
        self.processed_files_table = f"{self.silver_base_path}/_metadata/processed_files"
        self.pipeline_runs_table = f"{self.silver_base_path}/_metadata/pipeline_runs"
        self.quality_engine = quality_engine or DataQualityEngine(
            spark,
            delta_client=delta_client,
            quarantine_base_path=f"{self.silver_base_path}/quarantine",
        )

    def list_parquet_files(self, root_uri: str) -> list[BronzeFileInfo]:
        """Discover all non-empty Parquet files under a Bronze URI via Hadoop FS."""
        jvm = self.spark._jvm
        hconf = self.spark._jsc.hadoopConfiguration()
        root_path = jvm.org.apache.hadoop.fs.Path(root_uri)
        fs = root_path.getFileSystem(hconf)
        if not fs.exists(root_path):
            return []

        files: list[BronzeFileInfo] = []
        iterator = fs.listFiles(root_path, True)
        while iterator.hasNext():
            status = iterator.next()
            path_str = status.getPath().toString()
            if path_str.endswith(".parquet"):
                files.append(
                    BronzeFileInfo(
                        file_path=path_str,
                        file_size=int(status.getLen()),
                        modification_time=int(status.getModificationTime()),
                    )
                )
        files.sort(key=lambda item: item.file_path)
        return files

    def _get_processed_paths(self, dataset_key: str) -> set[str]:
        if not self.delta_client.table_exists(self.processed_files_table):
            return set()
        rows = (
            self.delta_client.read(self.processed_files_table)
            .where(F.col("dataset_name") == dataset_key)
            .select("file_path")
            .distinct()
            .collect()
        )
        return {row["file_path"] for row in rows}

    def _record_processed_files(
        self,
        dataset_key: str,
        files: list[BronzeFileInfo],
        run_id: str,
    ) -> None:
        if not files:
            return
        now = datetime.now(timezone.utc)
        rows = [
            (
                dataset_key,
                f.file_path,
                int(f.file_size),
                int(f.modification_time),
                run_id,
                now,
            )
            for f in files
        ]
        df = self.spark.createDataFrame(rows, schema=PROCESSED_FILES_SCHEMA)
        self.delta_client.merge(
            df,
            self.processed_files_table,
            merge_keys=("dataset_name", "file_path"),
        )

    def _record_pipeline_run(self, result: IncrementalRunResult, started_at: datetime) -> None:
        completed_at = datetime.now(timezone.utc)
        row = [
            (
                result.run_id,
                result.dataset_name,
                result.mode,
                int(result.files_processed),
                started_at,
                completed_at,
                int(result.records_read),
                int(result.records_written),
                int(result.records_rejected),
                result.status,
                result.error_message,
            )
        ]
        df = self.spark.createDataFrame(row, schema=PIPELINE_RUNS_SCHEMA)
        self.delta_client.write(df, self.pipeline_runs_table, mode="append")

    def process_batch_table(
        self,
        table_name: str,
        *,
        mode: str = "incremental",
        partition_substring: str | None = None,
        merge_schema: bool = True,
        reference_dfs: dict[str, DataFrame] | None = None,
        fail_before_commit: bool = False,
    ) -> IncrementalRunResult:
        if table_name not in BATCH_TRANSFORMERS:
            raise ValueError(f"Unsupported batch table: {table_name}")
        bronze_root = f"{self.bronze_reader.storage_scheme}://{self.bronze_reader.bucket}/{self.bronze_reader.batch_prefix}/{table_name}"
        target_path = f"{self.silver_base_path}/{table_name}"
        return self._run_pipeline(
            dataset_key=f"batch.{table_name}",
            bronze_root=bronze_root,
            target_path=target_path,
            reader_fn=lambda: self.bronze_reader.read_batch_table(table_name),
            transformer_fn=BATCH_TRANSFORMERS[table_name],
            dq_config=DEFAULT_BATCH_QUALITY_RULES[table_name],
            merge_keys=BATCH_MERGE_KEYS[table_name],
            mode=mode,
            partition_substring=partition_substring,
            merge_schema=merge_schema,
            reference_dfs=reference_dfs,
            fail_before_commit=fail_before_commit,
        )

    def process_streaming_domain(
        self,
        domain: str,
        *,
        mode: str = "incremental",
        partition_substring: str | None = None,
        merge_schema: bool = True,
        fail_before_commit: bool = False,
    ) -> IncrementalRunResult:
        if domain not in STREAMING_TRANSFORMERS:
            raise ValueError(f"Unsupported streaming domain: {domain}")
        bronze_root = f"{self.bronze_reader.storage_scheme}://{self.bronze_reader.bucket}/{self.bronze_reader.streaming_prefix}/{domain}"
        target_path = f"{self.silver_base_path}/streaming/{domain}"
        return self._run_pipeline(
            dataset_key=f"streaming.{domain}",
            bronze_root=bronze_root,
            target_path=target_path,
            reader_fn=lambda: self.bronze_reader.read_streaming_domain(domain, parse_payload=True),
            transformer_fn=STREAMING_TRANSFORMERS[domain],
            dq_config=DEFAULT_STREAMING_QUALITY_RULES[domain],
            merge_keys=STREAMING_MERGE_KEYS[domain],
            mode=mode,
            partition_substring=partition_substring,
            merge_schema=merge_schema,
            reference_dfs=None,
            fail_before_commit=fail_before_commit,
        )

    def _run_pipeline(
        self,
        *,
        dataset_key: str,
        bronze_root: str,
        target_path: str,
        reader_fn,
        transformer_fn,
        dq_config,
        merge_keys: tuple[str, ...],
        mode: str,
        partition_substring: str | None,
        merge_schema: bool,
        reference_dfs: dict[str, DataFrame] | None,
        fail_before_commit: bool,
    ) -> IncrementalRunResult:
        if mode not in {"incremental", "backfill"}:
            raise ValueError("mode must be 'incremental' or 'backfill'")

        run_id = uuid.uuid4().hex
        started_at = datetime.now(timezone.utc)
        discovered = self.list_parquet_files(bronze_root)

        if mode == "incremental":
            already_processed = self._get_processed_paths(dataset_key)
            pending_files = [f for f in discovered if f.file_path not in already_processed]
        else:
            pending_files = [
                f
                for f in discovered
                if (partition_substring is None or partition_substring in f.file_path)
            ]

        if not pending_files:
            result = IncrementalRunResult(
                run_id=run_id,
                dataset_name=dataset_key,
                mode=mode,
                files_discovered=len(discovered),
                files_processed=0,
                records_read=0,
                records_written=0,
                records_rejected=0,
                status="NO_OP",
                target_path=target_path,
            )
            self._record_pipeline_run(result, started_at)
            return result

        records_read = 0
        records_written = 0
        records_rejected = 0

        try:
            raw_df = reader_fn()
            pending_paths = [f.file_path for f in pending_files]
            if len(pending_paths) < len(discovered):
                raw_df = raw_df.where(F.input_file_name().isin(pending_paths))

            records_read = raw_df.count()
            transformed_df = transformer_fn(raw_df)
            dq_eval = self.quality_engine.evaluate(
                transformed_df,
                dq_config,
                reference_dfs=reference_dfs,
                run_id=run_id,
                quarantine_invalid=True,
            )

            records_written = dq_eval.report.valid_records
            records_rejected = dq_eval.report.quarantined_records

            if fail_before_commit:
                raise RuntimeError("Simulated pipeline failure before Silver commit")

            if records_written > 0:
                self.delta_client.merge(
                    dq_eval.valid_df,
                    target_path,
                    merge_keys=merge_keys,
                    merge_schema=merge_schema,
                )

            # Mark files as processed ONLY after Silver Delta merge succeeds
            self._record_processed_files(dataset_key, pending_files, run_id)

            result = IncrementalRunResult(
                run_id=run_id,
                dataset_name=dataset_key,
                mode=mode,
                files_discovered=len(discovered),
                files_processed=len(pending_files),
                records_read=records_read,
                records_written=records_written,
                records_rejected=records_rejected,
                status="SUCCESS",
                target_path=target_path,
            )
            self._record_pipeline_run(result, started_at)
            return result
        except Exception as exc:
            failed_result = IncrementalRunResult(
                run_id=run_id,
                dataset_name=dataset_key,
                mode=mode,
                files_discovered=len(discovered),
                files_processed=len(pending_files),
                records_read=records_read,
                records_written=0,
                records_rejected=records_rejected,
                status="FAILED",
                target_path=target_path,
                error_message=str(exc)[:1000],
            )
            self._record_pipeline_run(failed_result, started_at)
            raise
