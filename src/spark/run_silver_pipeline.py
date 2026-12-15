"""Unified Bronze-to-Silver Delta Lakehouse pipeline (supports local MinIO and GCP GCS)."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, "/opt/commercepulse")

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.delta_io import DeltaStorageClient
from src.spark.session import build_spark_session
from src.spark.silver.batch_transforms import BATCH_TRANSFORMERS
from src.spark.silver.incremental import IncrementalSilverProcessor
from src.spark.silver.modeling import (
    audit_silver_relationships,
    build_silver_order_items_enriched,
    build_silver_orders_enriched,
    build_silver_unified_streaming_events,
)
from src.spark.silver.streaming_transforms import STREAMING_TRANSFORMERS


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run CommercePulse Bronze-to-Silver Delta pipeline.")
    parser.add_argument("--mode", choices=("incremental", "backfill"), default="incremental")
    parser.add_argument("--partition", default=None, help="Optional partition substring for backfill.")
    parser.add_argument("--skip-modeling", action="store_true", help="Skip Silver integrated modeling tables.")
    parser.add_argument("--metrics-out", default=None, help="Optional JSON path to write run metrics.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    started = time.perf_counter()
    config = load_spark_minio_config(app_name="commercepulse-silver-delta-pipeline")
    spark = build_spark_session(config, enable_delta=True)
    spark.sparkContext.setLogLevel("WARN")

    try:
        reader = BronzeReader(
            spark,
            bucket=config.bronze_bucket,
            storage_scheme=config.storage_scheme,
        )
        delta = DeltaStorageClient(spark, base_uri=config.silver_base_uri)
        silver_base = delta.path_for("silver")

        processor = IncrementalSilverProcessor(
            spark,
            bronze_reader=reader,
            delta_client=delta,
            silver_base_path=silver_base,
        )

        batch_results = []
        for table_name in BATCH_TRANSFORMERS:
            res = processor.process_batch_table(
                table_name,
                mode=args.mode,
                partition_substring=args.partition,
            )
            batch_results.append(res.__dict__)
            print(
                f"[BATCH] {table_name}: status={res.status} files={res.files_processed}/{res.files_discovered} "
                f"read={res.records_read} written={res.records_written} rejected={res.records_rejected}"
            )

        streaming_results = []
        for domain in STREAMING_TRANSFORMERS:
            res = processor.process_streaming_domain(
                domain,
                mode=args.mode,
                partition_substring=args.partition,
            )
            streaming_results.append(res.__dict__)
            print(
                f"[STREAMING] {domain}: status={res.status} files={res.files_processed}/{res.files_discovered} "
                f"read={res.records_read} written={res.records_written} rejected={res.records_rejected}"
            )

        relationship_audits = []
        integrated_counts = {}
        if not args.skip_modeling:
            batch_tables = {
                name: delta.read(f"{silver_base}/{name}")
                for name in BATCH_TRANSFORMERS
                if delta.table_exists(f"{silver_base}/{name}")
            }
            audits = audit_silver_relationships(batch_tables)
            relationship_audits = [a.__dict__ for a in audits]

            if {"orders", "customers", "order_payments", "order_reviews"}.issubset(batch_tables.keys()):
                orders_enriched = build_silver_orders_enriched(
                    batch_tables["orders"],
                    batch_tables["customers"],
                    batch_tables["order_payments"],
                    batch_tables["order_reviews"],
                )
                delta.write(
                    orders_enriched,
                    f"{silver_base}/integrated/orders_enriched",
                    mode="overwrite",
                    allow_full_overwrite=True,
                    merge_schema=True,
                )
                integrated_counts["orders_enriched"] = orders_enriched.count()

            if {"order_items", "orders", "products", "sellers", "product_categories"}.issubset(batch_tables.keys()):
                items_enriched = build_silver_order_items_enriched(
                    batch_tables["order_items"],
                    batch_tables["orders"],
                    batch_tables["products"],
                    batch_tables["sellers"],
                    batch_tables["product_categories"],
                )
                delta.write(
                    items_enriched,
                    f"{silver_base}/integrated/order_items_enriched",
                    mode="overwrite",
                    allow_full_overwrite=True,
                    merge_schema=True,
                )
                integrated_counts["order_items_enriched"] = items_enriched.count()

            stream_tables = {
                domain: delta.read(f"{silver_base}/streaming/{domain}")
                for domain in STREAMING_TRANSFORMERS
                if delta.table_exists(f"{silver_base}/streaming/{domain}")
            }
            unified = build_silver_unified_streaming_events(
                streaming_orders=stream_tables.get("orders"),
                streaming_payments=stream_tables.get("payments"),
                streaming_inventory=stream_tables.get("inventory"),
                streaming_customer_events=stream_tables.get("customer_events"),
            )
            if unified is not None:
                delta.write(
                    unified,
                    f"{silver_base}/integrated/unified_streaming_events",
                    mode="overwrite",
                    allow_full_overwrite=True,
                    merge_schema=True,
                )
                integrated_counts["unified_streaming_events"] = unified.count()

        duration_s = round(time.perf_counter() - started, 2)
        summary = {
            "storage_backend": config.storage_backend,
            "bronze_base_uri": config.bronze_base_uri,
            "silver_base_uri": config.silver_base_uri,
            "mode": args.mode,
            "duration_seconds": duration_s,
            "batch": batch_results,
            "streaming": streaming_results,
            "integrated_counts": integrated_counts,
            "relationship_audits": relationship_audits,
        }
        if args.metrics_out:
            out_path = Path(args.metrics_out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"SILVER_PIPELINE_COMPLETE duration_s={duration_s} integrated={integrated_counts}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
