"""M4.7 Silver Data Modeling validation script executed via spark-submit."""

from __future__ import annotations

import sys

sys.path.insert(0, "/opt/commercepulse")

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.session import build_spark_session
from src.spark.silver.batch_transforms import BATCH_TRANSFORMERS
from src.spark.silver.modeling import (
    audit_silver_relationships,
    build_silver_order_items_enriched,
    build_silver_orders_enriched,
    build_silver_unified_streaming_events,
)
from src.spark.silver.streaming_transforms import STREAMING_TRANSFORMERS


def main() -> None:
    config = load_spark_minio_config(app_name="commercepulse-m47-modeling-validation")
    spark = build_spark_session(config, enable_delta=True)
    spark.sparkContext.setLogLevel("WARN")

    try:
        reader = BronzeReader(spark, bucket=config.minio_bucket)
        batch_silver = {
            name: fn(reader.read_batch_table(name))
            for name, fn in BATCH_TRANSFORMERS.items()
        }

        audits = audit_silver_relationships(batch_silver)
        assert len(audits) == 7
        for a in audits:
            print(
                f"REL_AUDIT {a.relationship}: child_rows={a.child_rows} "
                f"unmatched={a.unmatched_rows} dup_parent_keys={a.duplicate_parent_keys}"
            )
            assert a.duplicate_parent_keys == 0, f"Duplicate parent keys in {a.parent_table}"

        # Join correctness & row-count preservation (no fan-out)
        orders_enriched = build_silver_orders_enriched(
            batch_silver["orders"],
            batch_silver["customers"],
            batch_silver["order_payments"],
            batch_silver["order_reviews"],
        )
        assert orders_enriched.count() == batch_silver["orders"].count(), "orders_enriched changed row count!"
        assert orders_enriched.select("data_source").distinct().collect()[0]["data_source"] == "olist_batch"

        items_enriched = build_silver_order_items_enriched(
            batch_silver["order_items"],
            batch_silver["orders"],
            batch_silver["products"],
            batch_silver["sellers"],
            batch_silver["product_categories"],
        )
        assert items_enriched.count() == batch_silver["order_items"].count(), "items_enriched changed row count!"

        # Streaming unified events strictly separated from olist_batch
        stream_silver = {
            domain: fn(reader.read_streaming_domain(domain, parse_payload=True))
            for domain, fn in STREAMING_TRANSFORMERS.items()
        }
        unified_stream = build_silver_unified_streaming_events(
            streaming_orders=stream_silver["orders"],
            streaming_payments=stream_silver["payments"],
            streaming_inventory=stream_silver["inventory"],
            streaming_customer_events=stream_silver["customer_events"],
        )
        assert unified_stream is not None
        expected_stream_count = sum(df.count() for df in stream_silver.values())
        assert unified_stream.count() == expected_stream_count
        assert unified_stream.select("data_source").distinct().collect()[0]["data_source"] == "kafka_streaming"

        print("MODELING_M47_VALIDATION_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
