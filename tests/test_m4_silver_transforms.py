"""Tests for M4.3 Silver PySpark transformations (batch + streaming)."""

from __future__ import annotations

import subprocess

import pytest


def _spark_container_running() -> bool:
    try:
        out = subprocess.check_output(
            ["docker", "ps", "--filter", "name=commercepulse-spark", "--format", "{{.Names}}"],
            text=True,
            timeout=5,
        )
        return "commercepulse-spark" in out
    except Exception:
        return False


_SPARK_M43_TEST = """
from datetime import datetime, timezone
from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.session import build_spark_session
from src.spark.silver.batch_transforms import (
    BATCH_TRANSFORMERS,
    transform_orders,
    transform_order_payments,
    transform_products,
    transform_geolocation,
)
from src.spark.silver.streaming_transforms import STREAMING_TRANSFORMERS, transform_streaming_orders
from src.spark.silver.writer import SilverParquetWriter

cfg = load_spark_minio_config("m43-silver-tests")
spark = build_spark_session(cfg)
try:
    reader = BronzeReader(spark, bucket=cfg.minio_bucket)
    writer = SilverParquetWriter(base_uri=f"s3a://{cfg.minio_bucket}")

    # 1. Verify all 9 historical transforms against actual MinIO Bronze data
    expected_counts = {
        "product_categories": 73,
        "geolocation": 19015,
        "customers": 99441,
        "sellers": 3095,
        "products": 32951,
        "orders": 99441,
        "order_items": 112650,
        "order_payments": 103886,
        "order_reviews": 99224,
    }
    for tbl, fn in BATCH_TRANSFORMERS.items():
        sdf = fn(reader.read_batch_table(tbl))
        cnt = sdf.count()
        assert cnt == expected_counts[tbl], f"{tbl}: {cnt} != {expected_counts[tbl]}"
        assert "_silver_processed_at" in sdf.columns
        assert "_source_system" in sdf.columns

    # 2. Verify domain-aware null preservation & flags (products keeps 610 null categories; orders flags 1382 inversions)
    prod_df = transform_products(reader.read_batch_table("products"))
    assert prod_df.filter("category_name IS NULL").count() == 610
    assert prod_df.filter("is_zero_weight = true").count() == 4

    ord_df = transform_orders(reader.read_batch_table("orders"))
    assert ord_df.filter("has_lifecycle_inversion = true").count() > 0

    geo_df = transform_geolocation(reader.read_batch_table("geolocation"))
    assert geo_df.filter("is_within_brazil_bbox = false").count() == 4

    # 3. Verify streaming deduplication by event_id & payload parsing on actual MinIO streaming Bronze
    for domain, fn in STREAMING_TRANSFORMERS.items():
        sdf = fn(reader.read_streaming_domain(domain))
        total = sdf.count()
        distinct_ids = sdf.select("event_id").distinct().count()
        assert total > 0
        assert total == distinct_ids, f"streaming.{domain}: duplicates remain ({total} != {distinct_ids})"
        assert "raw_payload" in sdf.columns
        assert "ingestion_delay_seconds" in sdf.columns

    # 4. Verify invalid record filtering on synthetic edge cases
    ts = datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)
    bad_orders = spark.createDataFrame(
        [
            ("bad_id", "c1", "delivered", ts, None, None, None, None, ts, "olist.orders", "r1"),
            ("a" * 32, "b" * 32, "invalid_status", ts, None, None, None, None, ts, "olist.orders", "r1"),
        ],
        reader.read_batch_table("orders").schema,
    )
    assert transform_orders(bad_orders).count() == 0

    # 5. Verify Silver Parquet write & readback
    cat_target = writer.write(BATCH_TRANSFORMERS["product_categories"](reader.read_batch_table("product_categories")), "product_categories")
    assert spark.read.parquet(cat_target).count() == 73

    print("ALL_M43_SILVER_TESTS_PASSED")
finally:
    spark.stop()
"""


@pytest.mark.skipif(not _spark_container_running(), reason="commercepulse-spark not running")
def test_m43_silver_transformations_in_spark():
    cmd = (
        "cat << 'EOF' > /tmp/run_m43_tests.py\n"
        + _SPARK_M43_TEST
        + "\nEOF\n/opt/spark/bin/spark-submit /tmp/run_m43_tests.py"
    )
    proc = subprocess.run(
        ["docker", "exec", "commercepulse-spark", "bash", "-c", cmd],
        capture_output=True,
        text=True,
        timeout=240,
    )
    assert proc.returncode == 0, f"M4.3 Silver tests failed:\n{proc.stderr}\n{proc.stdout}"
    assert "ALL_M43_SILVER_TESTS_PASSED" in proc.stdout
