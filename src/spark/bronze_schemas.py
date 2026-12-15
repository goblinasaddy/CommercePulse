"""Explicit PySpark schemas and metadata definitions for M4.2 Bronze datasets."""

from __future__ import annotations

from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BATCH_TABLE_SCHEMAS: dict[str, StructType] = {
    "product_categories": StructType(
        [
            StructField("category_name", StringType(), False),
            StructField("category_name_en", StringType(), True),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "geolocation": StructType(
        [
            StructField("zip_code_prefix", StringType(), False),
            StructField("latitude", DoubleType(), False),
            StructField("longitude", DoubleType(), False),
            StructField("city", StringType(), False),
            StructField("state", StringType(), False),
            StructField("coordinate_sample_count", LongType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "customers": StructType(
        [
            StructField("customer_id", StringType(), False),
            StructField("customer_unique_id", StringType(), False),
            StructField("zip_code_prefix", StringType(), False),
            StructField("city", StringType(), False),
            StructField("state", StringType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "sellers": StructType(
        [
            StructField("seller_id", StringType(), False),
            StructField("zip_code_prefix", StringType(), False),
            StructField("city", StringType(), False),
            StructField("state", StringType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "products": StructType(
        [
            StructField("product_id", StringType(), False),
            StructField("category_name", StringType(), True),
            StructField("product_name_length", DoubleType(), True),
            StructField("product_description_length", DoubleType(), True),
            StructField("product_photos_qty", DoubleType(), True),
            StructField("product_weight_g", DoubleType(), True),
            StructField("product_length_cm", DoubleType(), True),
            StructField("product_height_cm", DoubleType(), True),
            StructField("product_width_cm", DoubleType(), True),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "orders": StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("order_status", StringType(), False),
            StructField("order_purchase_timestamp", TimestampType(), False),
            StructField("order_approved_at", TimestampType(), True),
            StructField("order_delivered_carrier_date", TimestampType(), True),
            StructField("order_delivered_customer_date", TimestampType(), True),
            StructField("order_estimated_delivery_date", DateType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "order_items": StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("order_item_id", LongType(), False),
            StructField("product_id", StringType(), False),
            StructField("seller_id", StringType(), False),
            StructField("shipping_limit_date", TimestampType(), False),
            StructField("price", DoubleType(), False),
            StructField("freight_value", DoubleType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "order_payments": StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("payment_sequential", LongType(), False),
            StructField("payment_type", StringType(), False),
            StructField("payment_installments", LongType(), False),
            StructField("payment_value", DoubleType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
    "order_reviews": StructType(
        [
            StructField("review_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("review_score", LongType(), False),
            StructField("review_comment_title", StringType(), True),
            StructField("review_comment_message", StringType(), True),
            StructField("review_creation_date", TimestampType(), False),
            StructField("review_answer_timestamp", TimestampType(), False),
            StructField("_ingested_at", TimestampType(), False),
            StructField("_source_table", StringType(), False),
            StructField("_pipeline_run_id", StringType(), False),
        ]
    ),
}

# Columns written by PyArrow as TIMESTAMP(NANOS, tz=UTC) and read via nanosAsLong=true
BATCH_NANOS_TIMESTAMP_COLS: dict[str, tuple[str, ...]] = {
    "orders": (
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
    ),
    "order_items": ("shipping_limit_date",),
    "order_reviews": ("review_creation_date", "review_answer_timestamp"),
}

STREAMING_DOMAINS: tuple[str, ...] = (
    "orders",
    "payments",
    "inventory",
    "customer_events",
)

STREAMING_ENVELOPE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_version", StringType(), False),
        StructField("event_timestamp", TimestampType(), False),
        StructField("producer", StringType(), False),
        StructField("data", StringType(), False),
        StructField("_kafka_topic", StringType(), False),
        StructField("_kafka_partition", LongType(), False),
        StructField("_kafka_offset", LongType(), False),
        StructField("_kafka_key", StringType(), True),
        StructField("_ingested_at", TimestampType(), False),
    ]
)

STREAMING_NANOS_TIMESTAMP_COLS: tuple[str, ...] = (
    "event_timestamp",
    "_ingested_at",
)
