"""M4.6 Incremental Silver Processing validation script executed via spark-submit."""

from __future__ import annotations

import sys
import uuid

sys.path.insert(0, "/opt/commercepulse")

from pyspark.sql import functions as F

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.delta_io import DeltaStorageClient
from src.spark.session import build_spark_session
from src.spark.silver.incremental import IncrementalSilverProcessor


def main() -> None:
    config = load_spark_minio_config(app_name="commercepulse-m46-incremental-validation")
    spark = build_spark_session(config, enable_delta=True)
    spark.sparkContext.setLogLevel("WARN")

    try:
        reader = BronzeReader(spark, bucket=config.minio_bucket)
        delta = DeltaStorageClient(spark, base_uri=f"s3a://{config.minio_bucket}")
        test_silver_rel = f"silver/_incremental_validation/{uuid.uuid4().hex}"
        silver_base = delta.path_for(test_silver_rel)

        processor = IncrementalSilverProcessor(
            spark,
            bronze_reader=reader,
            delta_client=delta,
            silver_base_path=silver_base,
        )

        # 1. Failed execution must NOT mark files as processed
        failed = False
        try:
            processor.process_batch_table("product_categories", fail_before_commit=True)
        except RuntimeError:
            failed = True
        assert failed, "Expected simulated failure"
        assert not delta.table_exists(processor.processed_files_table) or (
            delta.read(processor.processed_files_table)
            .where(F.col("dataset_name") == "batch.product_categories")
            .count()
            == 0
        ), "Failed run must not mark files as processed!"

        # 2. Recovery incremental run succeeds
        res1 = processor.process_batch_table("product_categories", mode="incremental")
        assert res1.status == "SUCCESS"
        assert res1.files_processed > 0
        assert res1.records_written > 0
        initial_count = delta.read(res1.target_path).count()

        # 3. Subsequent incremental run is NO_OP and creates zero duplicates
        res2 = processor.process_batch_table("product_categories", mode="incremental")
        assert res2.status == "NO_OP"
        assert res2.files_processed == 0
        assert delta.read(res1.target_path).count() == initial_count

        # 4. Controlled backfill re-processes without creating duplicates (Delta MERGE)
        res3 = processor.process_batch_table("product_categories", mode="backfill")
        assert res3.status == "SUCCESS"
        assert res3.files_processed == res1.files_processed
        assert delta.read(res1.target_path).count() == initial_count

        # 5. Streaming incremental + idempotent rerun
        s1 = processor.process_streaming_domain("orders", mode="incremental")
        assert s1.status == "SUCCESS"
        stream_count = delta.read(s1.target_path).count()
        s2 = processor.process_streaming_domain("orders", mode="incremental")
        assert s2.status == "NO_OP"
        assert delta.read(s1.target_path).count() == stream_count

        # 6. Pipeline runs metadata recorded (FAILED, SUCCESS, NO_OP)
        runs_df = delta.read(processor.pipeline_runs_table)
        statuses = {r["status"] for r in runs_df.select("status").collect()}
        assert {"FAILED", "SUCCESS", "NO_OP"}.issubset(statuses), f"Unexpected run statuses: {statuses}"

        # Clean up temporary validation path
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        fs_path = jvm.org.apache.hadoop.fs.Path(silver_base)
        fs = fs_path.getFileSystem(hconf)
        fs.delete(fs_path, True)

        print("INCREMENTAL_M46_VALIDATION_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
