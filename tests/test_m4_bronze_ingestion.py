"""Integration and schema-handling tests for M4.2 Spark Bronze ingestion."""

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


_SPARK_TEST_SCRIPT = """
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from src.spark.config import load_spark_minio_config
from src.spark.session import build_spark_session
from src.spark.bronze_reader import BronzeReader, BronzeIngestionError, BronzeSchemaError
from src.spark.inspection import inspect_dataframe

cfg = load_spark_minio_config("m42-bronze-tests")
spark = build_spark_session(cfg)
try:
    reader = BronzeReader(spark, bucket=cfg.minio_bucket)

    # 1. All 9 historical datasets
    expected_batch_counts = {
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
    batch_dfs = reader.read_batch_tables()
    assert set(batch_dfs.keys()) == set(expected_batch_counts.keys())
    for tbl, exp_cnt in expected_batch_counts.items():
        rep = inspect_dataframe(batch_dfs[tbl], tbl)
        assert rep.row_count == exp_cnt, f"{tbl}: {rep.row_count} != {exp_cnt}"

    # 2. All 4 streaming domains + nested payload access
    stream_dfs = reader.read_streaming_domains(parse_payload=True)
    assert set(stream_dfs.keys()) == {"orders", "payments", "inventory", "customer_events"}
    for domain, df in stream_dfs.items():
        rep = inspect_dataframe(df, f"streaming.{domain}", id_col="event_id")
        assert rep.row_count > 0, f"Expected non-empty streaming.{domain}"
        assert "payload_map" in df.columns
        assert rep.duplicate_id_count is not None

    # 3. Missing dataset raises clear BronzeIngestionError
    try:
        reader.read_batch_table("orders", path_override="s3a://commercepulse-bronze/bronze/olist/does_not_exist/")
        raise AssertionError("Expected BronzeIngestionError")
    except BronzeIngestionError as exc:
        assert "not found" in str(exc).lower()

    # 4. Empty dataset handled safely
    empty_path = "/tmp/m42_empty_categories"
    empty_df = spark.createDataFrame([], batch_dfs["product_categories"].schema)
    empty_df.write.mode("overwrite").parquet(empty_path)
    loaded_empty = reader.read_batch_table("product_categories", path_override=empty_path)
    empty_rep = inspect_dataframe(loaded_empty, "empty_categories")
    assert empty_rep.row_count == 0

    # 5. Missing optional column safely filled with NULL
    no_opt_path = "/tmp/m42_missing_opt_cat"
    batch_dfs["product_categories"].drop("category_name_en").write.mode("overwrite").parquet(no_opt_path)
    loaded_opt = reader.read_batch_table("product_categories", path_override=no_opt_path)
    assert "category_name_en" in loaded_opt.columns

    # 6. Missing required column raises BronzeSchemaError (when enforce_read_schema=False)
    bad_req_path = "/tmp/m42_missing_req_cat"
    batch_dfs["product_categories"].drop("category_name").write.mode("overwrite").parquet(bad_req_path)
    try:
        reader.read_batch_table("product_categories", path_override=bad_req_path, enforce_read_schema=False)
        raise AssertionError("Expected BronzeSchemaError")
    except BronzeSchemaError as exc:
        assert "category_name" in str(exc)

    print("ALL_M42_SPARK_TESTS_PASSED")
finally:
    spark.stop()
"""


@pytest.mark.skipif(
    not _spark_container_running(),
    reason="commercepulse-spark Docker container is not running",
)
def test_m42_bronze_readers_and_schema_handling_in_spark():
    cmd = (
        "cat << 'EOF' > /tmp/run_m42_tests.py\n"
        + _SPARK_TEST_SCRIPT
        + "\nEOF\n/opt/spark/bin/spark-submit /tmp/run_m42_tests.py"
    )
    proc = subprocess.run(
        ["docker", "exec", "commercepulse-spark", "bash", "-c", cmd],
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert proc.returncode == 0, f"M4.2 Spark tests failed:\n{proc.stderr}\n{proc.stdout}"
    assert "ALL_M42_SPARK_TESTS_PASSED" in proc.stdout
