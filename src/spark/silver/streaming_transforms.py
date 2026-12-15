"""PySpark Silver transformations for all 4 Kafka streaming Bronze domains."""

from __future__ import annotations

from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType

from src.spark.silver.common import (
    attach_silver_metadata,
    clean_string,
    deduplicate_by_key,
)

DOMAIN_EVENT_TYPES: dict[str, tuple[str, ...]] = {
    "orders": ("order_created", "order_cancelled", "order_shipped", "order_delivered"),
    "payments": (
        "payment_initiated",
        "payment_completed",
        "payment_failed",
        "payment_refunded",
    ),
    "inventory": ("stock_increased", "stock_decreased", "stock_reserved"),
    "customer_events": ("product_viewed", "product_added_to_cart", "checkout_started"),
}


def _base_streaming_clean(df: DataFrame, domain: str) -> DataFrame:
    valid_types = DOMAIN_EVENT_TYPES[domain]
    cleaned = (
        df.withColumn("event_id", clean_string(F.col("event_id"), lowercase=True))
        .withColumn("event_type", clean_string(F.col("event_type"), lowercase=True))
        .withColumn("event_version", clean_string(F.col("event_version")))
        .withColumn("producer", clean_string(F.col("producer")))
        .withColumn("raw_payload", F.col("data"))
        .filter(
            F.col("event_id").isNotNull()
            & F.col("event_type").isin(*valid_types)
            & (F.col("event_version") == "1.0")
            & F.col("event_timestamp").isNotNull()
        )
        .withColumn("event_date", F.to_date(F.col("event_timestamp")))
        .withColumn(
            "ingestion_delay_seconds",
            (
                F.unix_timestamp(F.col("_ingested_at"))
                - F.unix_timestamp(F.col("event_timestamp"))
            ).cast("long"),
        )
    )
    return deduplicate_by_key(cleaned, ("event_id",), (F.col("_ingested_at"),))


def transform_streaming_orders(df: DataFrame) -> DataFrame:
    base = _base_streaming_clean(df, "orders")
    out = (
        base.withColumn("order_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.order_id"), lowercase=True))
        .withColumn("customer_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.customer_id"), lowercase=True))
        .withColumn("order_status", clean_string(F.get_json_object(F.col("raw_payload"), "$.order_status"), lowercase=True))
        .withColumn(
            "total_amount",
            F.get_json_object(F.col("raw_payload"), "$.total_amount").cast(DecimalType(10, 2)),
        )
        .withColumn("currency", clean_string(F.get_json_object(F.col("raw_payload"), "$.currency")))
        .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
    )
    return attach_silver_metadata(out, "kafka_streaming")


def transform_streaming_payments(df: DataFrame) -> DataFrame:
    base = _base_streaming_clean(df, "payments")
    out = (
        base.withColumn("order_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.order_id"), lowercase=True))
        .withColumn(
            "payment_sequential",
            F.get_json_object(F.col("raw_payload"), "$.payment_sequential").cast(IntegerType()),
        )
        .withColumn("payment_type", clean_string(F.get_json_object(F.col("raw_payload"), "$.payment_type"), lowercase=True))
        .withColumn(
            "payment_value",
            F.coalesce(
                F.get_json_object(F.col("raw_payload"), "$.payment_value"),
                F.get_json_object(F.col("raw_payload"), "$.refund_amount"),
            ).cast(DecimalType(10, 2)),
        )
        .withColumn("currency", clean_string(F.get_json_object(F.col("raw_payload"), "$.currency")))
        .filter(F.col("order_id").isNotNull())
    )
    return attach_silver_metadata(out, "kafka_streaming")


def transform_streaming_inventory(df: DataFrame) -> DataFrame:
    base = _base_streaming_clean(df, "inventory")
    out = (
        base.withColumn("product_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.product_id"), lowercase=True))
        .withColumn("seller_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.seller_id"), lowercase=True))
        .withColumn("order_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.order_id"), lowercase=True))
        .withColumn(
            "quantity_delta",
            F.coalesce(
                F.get_json_object(F.col("raw_payload"), "$.quantity_delta"),
                F.get_json_object(F.col("raw_payload"), "$.quantity_reserved"),
            ).cast(IntegerType()),
        )
        .withColumn(
            "stock_level_after",
            F.coalesce(
                F.get_json_object(F.col("raw_payload"), "$.new_stock_level"),
                F.get_json_object(F.col("raw_payload"), "$.available_stock_after"),
            ).cast(IntegerType()),
        )
        .filter(F.col("product_id").isNotNull())
    )
    return attach_silver_metadata(out, "kafka_streaming")


def transform_streaming_customer_events(df: DataFrame) -> DataFrame:
    base = _base_streaming_clean(df, "customer_events")
    out = (
        base.withColumn("customer_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.customer_id"), lowercase=True))
        .withColumn("product_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.product_id"), lowercase=True))
        .withColumn("session_id", clean_string(F.get_json_object(F.col("raw_payload"), "$.session_id")))
        .withColumn(
            "cart_total",
            F.get_json_object(F.col("raw_payload"), "$.cart_total").cast(DecimalType(10, 2)),
        )
        .filter(F.col("customer_id").isNotNull())
    )
    return attach_silver_metadata(out, "kafka_streaming")


STREAMING_TRANSFORMERS: dict[str, Callable[[DataFrame], DataFrame]] = {
    "orders": transform_streaming_orders,
    "payments": transform_streaming_payments,
    "inventory": transform_streaming_inventory,
    "customer_events": transform_streaming_customer_events,
}
