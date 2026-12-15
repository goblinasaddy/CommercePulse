"""PySpark Silver transformations for all 9 historical Olist Bronze datasets."""

from __future__ import annotations

from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType

from src.spark.silver.common import (
    attach_silver_metadata,
    clean_string,
    deduplicate_by_key,
    normalize_state,
    normalize_zip_prefix,
)

VALID_ORDER_STATUSES = (
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
)

VALID_PAYMENT_TYPES = (
    "credit_card",
    "boleto",
    "voucher",
    "debit_card",
    "not_defined",
)


def transform_customers(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("customer_id", clean_string(F.col("customer_id"), lowercase=True))
        .withColumn("customer_unique_id", clean_string(F.col("customer_unique_id"), lowercase=True))
        .withColumn("zip_code_prefix", normalize_zip_prefix(F.col("zip_code_prefix")))
        .withColumn("city", clean_string(F.col("city"), lowercase=True))
        .withColumn("state", normalize_state(F.col("state")))
        .filter(
            F.col("customer_id").rlike(r"^[0-9a-f]{32}$")
            & F.col("customer_unique_id").rlike(r"^[0-9a-f]{32}$")
        )
    )
    out = deduplicate_by_key(out, ("customer_id",), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_orders(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("order_id", clean_string(F.col("order_id"), lowercase=True))
        .withColumn("customer_id", clean_string(F.col("customer_id"), lowercase=True))
        .withColumn("order_status", clean_string(F.col("order_status"), lowercase=True))
        .filter(
            F.col("order_id").rlike(r"^[0-9a-f]{32}$")
            & F.col("customer_id").rlike(r"^[0-9a-f]{32}$")
            & F.col("order_status").isin(*VALID_ORDER_STATUSES)
            & F.col("order_purchase_timestamp").isNotNull()
        )
        .withColumn(
            "has_lifecycle_inversion",
            (
                F.col("order_delivered_carrier_date").isNotNull()
                & F.col("order_approved_at").isNotNull()
                & (F.col("order_delivered_carrier_date") < F.col("order_approved_at"))
            )
            | (
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_delivered_carrier_date").isNotNull()
                & (F.col("order_delivered_customer_date") < F.col("order_delivered_carrier_date"))
            ),
        )
    )
    out = deduplicate_by_key(out, ("order_id",), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_order_items(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("order_id", clean_string(F.col("order_id"), lowercase=True))
        .withColumn("order_item_id", F.col("order_item_id").cast(IntegerType()))
        .withColumn("product_id", clean_string(F.col("product_id"), lowercase=True))
        .withColumn("seller_id", clean_string(F.col("seller_id"), lowercase=True))
        .withColumn("price", F.col("price").cast(DecimalType(10, 2)))
        .withColumn("freight_value", F.col("freight_value").cast(DecimalType(10, 2)))
        .withColumn(
            "item_total_amount",
            (F.col("price") + F.col("freight_value")).cast(DecimalType(10, 2)),
        )
        .filter(
            F.col("order_id").rlike(r"^[0-9a-f]{32}$")
            & (F.col("order_item_id") >= 1)
            & F.col("product_id").rlike(r"^[0-9a-f]{32}$")
            & F.col("seller_id").rlike(r"^[0-9a-f]{32}$")
            & (F.col("price") > 0)
            & (F.col("freight_value") >= 0)
        )
    )
    out = deduplicate_by_key(out, ("order_id", "order_item_id"), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_order_payments(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("order_id", clean_string(F.col("order_id"), lowercase=True))
        .withColumn("payment_sequential", F.col("payment_sequential").cast(IntegerType()))
        .withColumn("payment_type", clean_string(F.col("payment_type"), lowercase=True))
        .withColumn("payment_installments", F.col("payment_installments").cast(IntegerType()))
        .withColumn("payment_value", F.col("payment_value").cast(DecimalType(10, 2)))
        .filter(
            F.col("order_id").rlike(r"^[0-9a-f]{32}$")
            & (F.col("payment_sequential") >= 1)
            & F.col("payment_type").isin(*VALID_PAYMENT_TYPES)
            & (F.col("payment_installments") >= 0)
            & (F.col("payment_value") >= 0)
        )
    )
    out = deduplicate_by_key(out, ("order_id", "payment_sequential"), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_order_reviews(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("review_id", clean_string(F.col("review_id"), lowercase=True))
        .withColumn("order_id", clean_string(F.col("order_id"), lowercase=True))
        .withColumn("review_score", F.col("review_score").cast(IntegerType()))
        .withColumn("review_comment_title", clean_string(F.col("review_comment_title")))
        .withColumn("review_comment_message", clean_string(F.col("review_comment_message")))
        .filter(
            F.col("review_id").rlike(r"^[0-9a-f]{32}$")
            & F.col("order_id").rlike(r"^[0-9a-f]{32}$")
            & F.col("review_score").between(1, 5)
            & F.col("review_creation_date").isNotNull()
            & F.col("review_answer_timestamp").isNotNull()
        )
    )
    out = deduplicate_by_key(out, ("review_id", "order_id"), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_products(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("product_id", clean_string(F.col("product_id"), lowercase=True))
        .withColumn("category_name", clean_string(F.col("category_name"), lowercase=True))
        .withColumn("product_name_length", F.col("product_name_length").cast(IntegerType()))
        .withColumn(
            "product_description_length",
            F.col("product_description_length").cast(IntegerType()),
        )
        .withColumn("product_photos_qty", F.col("product_photos_qty").cast(IntegerType()))
        .withColumn("product_weight_g", F.col("product_weight_g").cast(IntegerType()))
        .withColumn("product_length_cm", F.col("product_length_cm").cast(IntegerType()))
        .withColumn("product_height_cm", F.col("product_height_cm").cast(IntegerType()))
        .withColumn("product_width_cm", F.col("product_width_cm").cast(IntegerType()))
        .withColumn(
            "is_zero_weight",
            F.col("product_weight_g").isNotNull() & (F.col("product_weight_g") == 0),
        )
        .filter(F.col("product_id").rlike(r"^[0-9a-f]{32}$"))
    )
    out = deduplicate_by_key(out, ("product_id",), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_sellers(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("seller_id", clean_string(F.col("seller_id"), lowercase=True))
        .withColumn("zip_code_prefix", normalize_zip_prefix(F.col("zip_code_prefix")))
        .withColumn("city", clean_string(F.col("city"), lowercase=True))
        .withColumn("state", normalize_state(F.col("state")))
        .filter(F.col("seller_id").rlike(r"^[0-9a-f]{32}$"))
    )
    out = deduplicate_by_key(out, ("seller_id",), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_geolocation(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("zip_code_prefix", normalize_zip_prefix(F.col("zip_code_prefix")))
        .withColumn("city", clean_string(F.col("city"), lowercase=True))
        .withColumn("state", normalize_state(F.col("state")))
        .withColumn(
            "is_within_brazil_bbox",
            F.col("latitude").between(-34.0, 6.0) & F.col("longitude").between(-75.0, -32.0),
        )
        .filter(
            F.col("zip_code_prefix").isNotNull()
            & F.col("latitude").between(-90.0, 90.0)
            & F.col("longitude").between(-180.0, 180.0)
        )
    )
    out = deduplicate_by_key(out, ("zip_code_prefix",), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


def transform_product_categories(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("category_name", clean_string(F.col("category_name"), lowercase=True))
        .withColumn("category_name_en", clean_string(F.col("category_name_en"), lowercase=True))
        .filter(F.col("category_name").isNotNull())
    )
    out = deduplicate_by_key(out, ("category_name",), (F.col("_ingested_at"),))
    return attach_silver_metadata(out, "olist_batch")


BATCH_TRANSFORMERS: dict[str, Callable[[DataFrame], DataFrame]] = {
    "customers": transform_customers,
    "orders": transform_orders,
    "order_items": transform_order_items,
    "order_payments": transform_order_payments,
    "order_reviews": transform_order_reviews,
    "products": transform_products,
    "sellers": transform_sellers,
    "geolocation": transform_geolocation,
    "product_categories": transform_product_categories,
}
