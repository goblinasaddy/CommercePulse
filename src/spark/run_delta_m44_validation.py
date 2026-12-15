"""M4.4 Delta Lake validation script executed via spark-submit against MinIO."""

from __future__ import annotations

import os
import sys
import uuid

sys.path.insert(0, "/opt/commercepulse")

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.delta_io import DeltaStorageClient
from src.spark.session import build_spark_session
from src.spark.silver.batch_transforms import transform_customers


def main() -> None:
    config = load_spark_minio_config(app_name="commercepulse-m44-delta-validation")
    spark = build_spark_session(config, enable_delta=True)
    spark.sparkContext.setLogLevel("WARN")

    try:
        reader = BronzeReader(spark, bucket=config.minio_bucket)
        customers_bronze = reader.read_batch_table("customers")
        customers_silver = transform_customers(customers_bronze)

        batch_1 = customers_silver.limit(100)
        batch_2 = customers_silver.exceptAll(batch_1).limit(50)

        delta = DeltaStorageClient(spark, base_uri=f"s3a://{config.minio_bucket}")
        test_rel_path = f"silver/_delta_validation/{uuid.uuid4().hex}"
        table_path = delta.path_for(test_rel_path)

        # 1. Create Delta table
        delta.write(batch_1, table_path, mode="overwrite", allow_full_overwrite=True)
        assert delta.table_exists(table_path), "Delta table should exist after initial write"
        v0_count = delta.read(table_path).count()
        assert v0_count == 100, f"Expected 100 rows at version 0, got {v0_count}"

        # 2. Append records
        delta.write(batch_2, table_path, mode="append")
        v1_count = delta.read(table_path).count()
        assert v1_count == 150, f"Expected 150 rows at version 1, got {v1_count}"

        # 3. Inspect table history
        history_df = delta.history(table_path)
        history_versions = [row["version"] for row in history_df.select("version").collect()]
        assert 0 in history_versions and 1 in history_versions, f"Missing versions in history: {history_versions}"

        # 4. Time travel to version 0
        v0_df = delta.read(table_path, version=0)
        assert v0_df.count() == 100, "Time travel to version 0 did not return 100 rows"

        # 5. Overwrite protection
        overwrite_blocked = False
        try:
            delta.write(batch_1, table_path, mode="overwrite", allow_full_overwrite=False)
        except ValueError:
            overwrite_blocked = True
        assert overwrite_blocked, "Expected ValueError when allow_full_overwrite=False"

        # 6. Schema enforcement (reject extra column by default)
        evolved_df = batch_2.withColumn("loyalty_tier", F.lit("gold"))
        schema_rejected = False
        try:
            delta.write(evolved_df, table_path, mode="append", merge_schema=False)
        except Exception:
            schema_rejected = True
        assert schema_rejected, "Expected schema enforcement error without merge_schema=True"

        # 7. Controlled schema evolution (merge_schema=True)
        delta.write(evolved_df, table_path, mode="append", merge_schema=True)
        v2_df = delta.read(table_path)
        assert "loyalty_tier" in v2_df.columns
        assert v2_df.count() == 200, f"Expected 200 rows after schema evolution append, got {v2_df.count()}"

        # 8. Failed write atomicity (simulate mid-task exception during append)
        @F.udf(IntegerType())
        def fail_on_row(val: str) -> int:
            raise RuntimeError("Simulated mid-write task failure")

        failing_df = batch_1.limit(5).withColumn("bad_col", fail_on_row(F.col("customer_id")))
        write_failed = False
        try:
            delta.write(failing_df, table_path, mode="append", merge_schema=True)
        except Exception:
            write_failed = True
        assert write_failed, "Expected simulated write failure"
        assert delta.read(table_path).count() == 200, "Table corrupted after failed write!"

        # Clean up temporary validation path in MinIO via Hadoop FileSystem
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        fs_path = jvm.org.apache.hadoop.fs.Path(table_path)
        fs = fs_path.getFileSystem(hconf)
        fs.delete(fs_path, True)

        print("DELTA_M44_VALIDATION_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
