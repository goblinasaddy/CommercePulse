"""M4.5 Data Quality Framework validation script executed via spark-submit."""

from __future__ import annotations

import json
import sys
import uuid

sys.path.insert(0, "/opt/commercepulse")

from pyspark.sql import functions as F

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.delta_io import DeltaStorageClient
from src.spark.quality import (
    DEFAULT_BATCH_QUALITY_RULES,
    DEFAULT_STREAMING_QUALITY_RULES,
    DataQualityEngine,
)
from src.spark.session import build_spark_session
from src.spark.silver.batch_transforms import transform_customers, transform_orders
from src.spark.silver.streaming_transforms import STREAMING_TRANSFORMERS


def main() -> None:
    config = load_spark_minio_config(app_name="commercepulse-m45-dq-validation")
    spark = build_spark_session(config, enable_delta=True)
    spark.sparkContext.setLogLevel("WARN")

    try:
        reader = BronzeReader(spark, bucket=config.minio_bucket)
        customers_silver = transform_customers(reader.read_batch_table("customers"))
        orders_silver = transform_orders(reader.read_batch_table("orders"))
        streaming_orders_silver = STREAMING_TRANSFORMERS["orders"](
            reader.read_streaming_domain("orders", parse_payload=True)
        )

        delta = DeltaStorageClient(spark, base_uri=f"s3a://{config.minio_bucket}")
        quarantine_rel = f"silver/_dq_validation_quarantine/{uuid.uuid4().hex}"
        quarantine_base = delta.path_for(quarantine_rel)
        engine = DataQualityEngine(
            spark,
            delta_client=delta,
            quarantine_base_path=quarantine_base,
        )

        # 1. Clean customers & orders on real Silver data
        cust_eval = engine.evaluate(
            customers_silver.limit(500),
            DEFAULT_BATCH_QUALITY_RULES["customers"],
            run_id="m45-clean-customers",
        )
        assert cust_eval.report.passed, f"Clean customers failed DQ: {cust_eval.report.to_dict()}"
        assert cust_eval.report.quarantined_records == 0

        # 2. Inject invalid records into orders (bad status, null customer_id, orphan FK, duplicate PK)
        sample_orders = orders_silver.limit(20)
        first_row = sample_orders.limit(1)
        bad_status = first_row.withColumn("order_id", F.lit("bad_status_001")).withColumn(
            "order_status", F.lit("unknown_state")
        )
        orphan_fk = first_row.withColumn("order_id", F.lit("orphan_fk_002")).withColumn(
            "customer_id", F.lit("missing_customer_999")
        )
        duplicate_pk = first_row  # duplicates existing order_id in sample_orders

        mixed_orders = sample_orders.unionByName(bad_status).unionByName(orphan_fk).unionByName(duplicate_pk)
        orders_eval = engine.evaluate(
            mixed_orders,
            DEFAULT_BATCH_QUALITY_RULES["orders"],
            reference_dfs={"customers": customers_silver},
            run_id="m45-mixed-orders",
        )
        assert not orders_eval.report.passed
        # 20 original + 3 injected = 23 total; 1 bad_status + 1 orphan_fk + 2 duplicate_pk rows = 4 quarantined
        assert orders_eval.report.total_records == 23
        assert orders_eval.report.quarantined_records == 4, (
            f"Expected 4 quarantined rows, got {orders_eval.report.quarantined_records}"
        )
        assert orders_eval.report.valid_records == 19
        assert orders_eval.report.quarantine_path is not None
        quarantined_read = delta.read(orders_eval.report.quarantine_path)
        assert quarantined_read.count() == 4
        assert "_dq_failure_reason" in quarantined_read.columns

        # 3. Streaming domain uniqueness & validity on real data
        stream_eval = engine.evaluate(
            streaming_orders_silver,
            DEFAULT_STREAMING_QUALITY_RULES["orders"],
            run_id="m45-streaming-orders",
        )
        assert stream_eval.report.passed, f"Streaming orders DQ failed: {stream_eval.report.to_dict()}"

        # 4. Schema check failure (missing required column)
        broken_schema_df = customers_silver.limit(5).drop("customer_unique_id")
        schema_eval = engine.evaluate(
            broken_schema_df,
            DEFAULT_BATCH_QUALITY_RULES["customers"],
            run_id="m45-broken-schema",
        )
        assert not schema_eval.report.passed
        assert any(c.check_name == "required_columns" and not c.passed for c in schema_eval.report.checks)

        # Verify JSON report serialization
        report_json = json.dumps(orders_eval.report.to_dict())
        assert "m45-mixed-orders" in report_json

        # Clean up temporary quarantine path
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        fs_path = jvm.org.apache.hadoop.fs.Path(quarantine_base)
        fs = fs_path.getFileSystem(hconf)
        fs.delete(fs_path, True)

        print("DQ_M45_VALIDATION_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
