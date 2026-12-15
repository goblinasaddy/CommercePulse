"""M4.7 Silver Data Modeling, Relationship Validation, and Integrated Datasets."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class RelationshipAudit:
    """Referential relationship summary between two Silver tables."""

    relationship: str
    child_table: str
    parent_table: str
    child_rows: int
    unmatched_rows: int
    duplicate_parent_keys: int


def audit_silver_relationships(tables: dict[str, DataFrame]) -> list[RelationshipAudit]:
    """Audit all expected foreign-key relationships across Silver historical datasets."""
    specs = [
        ("orders_to_customers", "orders", "customer_id", "customers", "customer_id"),
        ("order_items_to_orders", "order_items", "order_id", "orders", "order_id"),
        ("order_items_to_products", "order_items", "product_id", "products", "product_id"),
        ("order_items_to_sellers", "order_items", "seller_id", "sellers", "seller_id"),
        ("order_payments_to_orders", "order_payments", "order_id", "orders", "order_id"),
        ("order_reviews_to_orders", "order_reviews", "order_id", "orders", "order_id"),
        ("products_to_categories", "products", "category_name", "product_categories", "category_name"),
    ]
    audits: list[RelationshipAudit] = []
    for name, child_tbl, child_col, parent_tbl, parent_col in specs:
        if child_tbl not in tables or parent_tbl not in tables:
            continue
        child_df = tables[child_tbl]
        parent_df = tables[parent_tbl]
        child_rows = child_df.count()
        parent_keys = (
            parent_df.select(F.col(parent_col).alias("_pk"))
            .where(F.col("_pk").isNotNull())
        )
        dup_parent_keys = (
            parent_keys.groupBy("_pk").count().where(F.col("count") > 1).count()
        )
        unmatched_rows = (
            child_df.where(F.col(child_col).isNotNull())
            .join(parent_keys.dropDuplicates(), child_df[child_col] == parent_keys["_pk"], "left_anti")
            .count()
        )
        audits.append(
            RelationshipAudit(
                relationship=name,
                child_table=child_tbl,
                parent_table=parent_tbl,
                child_rows=child_rows,
                unmatched_rows=unmatched_rows,
                duplicate_parent_keys=dup_parent_keys,
            )
        )
    return audits


def build_silver_orders_enriched(
    orders: DataFrame,
    customers: DataFrame,
    order_payments: DataFrame,
    order_reviews: DataFrame,
) -> DataFrame:
    """Order-grain Silver dataset enriched with customer, payment, and review attributes."""
    pay_summary = order_payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("order_payment_total"),
        F.count(F.lit(1)).alias("payment_count"),
        F.first("payment_type", ignorenulls=True).alias("primary_payment_type"),
    )
    rev_summary = order_reviews.groupBy("order_id").agg(
        F.avg("review_score").alias("review_score_avg"),
        F.count(F.lit(1)).alias("review_count"),
    )
    cust_cols = customers.select(
        "customer_id",
        "customer_unique_id",
        F.col("zip_code_prefix").alias("customer_zip_code_prefix"),
        F.col("city").alias("customer_city"),
        F.col("state").alias("customer_state"),
    )

    return (
        orders.join(cust_cols, on="customer_id", how="left")
        .join(pay_summary, on="order_id", how="left")
        .join(rev_summary, on="order_id", how="left")
        .withColumn("has_unmatched_customer", F.col("customer_unique_id").isNull())
        .withColumn("data_source", F.lit("olist_batch"))
    )


def build_silver_order_items_enriched(
    order_items: DataFrame,
    orders: DataFrame,
    products: DataFrame,
    sellers: DataFrame,
    product_categories: DataFrame,
) -> DataFrame:
    """Order-item-grain Silver dataset enriched with order, product, category, and seller attributes."""
    ord_cols = orders.select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
    )
    prod_cols = products.select(
        "product_id",
        "category_name",
        "product_weight_g",
        "is_zero_weight",
    ).join(
        product_categories.select("category_name", "category_name_en"),
        on="category_name",
        how="left",
    )
    seller_cols = sellers.select(
        "seller_id",
        F.col("zip_code_prefix").alias("seller_zip_code_prefix"),
        F.col("city").alias("seller_city"),
        F.col("state").alias("seller_state"),
    )

    return (
        order_items.join(ord_cols, on="order_id", how="left")
        .join(prod_cols, on="product_id", how="left")
        .join(seller_cols, on="seller_id", how="left")
        .withColumn("has_unmatched_order", F.col("order_status").isNull())
        .withColumn("has_unmatched_seller", F.col("seller_state").isNull())
        .withColumn("data_source", F.lit("olist_batch"))
    )


def build_silver_unified_streaming_events(
    *,
    streaming_orders: DataFrame | None = None,
    streaming_payments: DataFrame | None = None,
    streaming_inventory: DataFrame | None = None,
    streaming_customer_events: DataFrame | None = None,
) -> DataFrame | None:
    """Normalize and union all simulated Kafka streaming Silver domains, strictly separate from Olist batch."""
    frames: list[DataFrame] = []

    if streaming_orders is not None:
        frames.append(
            streaming_orders.select(
                "event_id",
                F.lit("orders").alias("event_domain"),
                "event_type",
                "event_version",
                "event_timestamp",
                "event_date",
                "order_id",
                "customer_id",
                F.lit(None).cast("string").alias("product_id"),
                F.lit(None).cast("string").alias("seller_id"),
                F.col("total_amount").cast("decimal(10,2)").alias("amount"),
                "currency",
                "ingestion_delay_seconds",
                "_ingested_at",
            )
        )
    if streaming_payments is not None:
        frames.append(
            streaming_payments.select(
                "event_id",
                F.lit("payments").alias("event_domain"),
                "event_type",
                "event_version",
                "event_timestamp",
                "event_date",
                "order_id",
                F.lit(None).cast("string").alias("customer_id"),
                F.lit(None).cast("string").alias("product_id"),
                F.lit(None).cast("string").alias("seller_id"),
                F.col("payment_value").cast("decimal(10,2)").alias("amount"),
                "currency",
                "ingestion_delay_seconds",
                "_ingested_at",
            )
        )
    if streaming_inventory is not None:
        frames.append(
            streaming_inventory.select(
                "event_id",
                F.lit("inventory").alias("event_domain"),
                "event_type",
                "event_version",
                "event_timestamp",
                "event_date",
                "order_id",
                F.lit(None).cast("string").alias("customer_id"),
                "product_id",
                "seller_id",
                F.lit(None).cast("decimal(10,2)").alias("amount"),
                F.lit(None).cast("string").alias("currency"),
                "ingestion_delay_seconds",
                "_ingested_at",
            )
        )
    if streaming_customer_events is not None:
        frames.append(
            streaming_customer_events.select(
                "event_id",
                F.lit("customer_events").alias("event_domain"),
                "event_type",
                "event_version",
                "event_timestamp",
                "event_date",
                F.lit(None).cast("string").alias("order_id"),
                "customer_id",
                "product_id",
                F.lit(None).cast("string").alias("seller_id"),
                F.lit(None).cast("decimal(10,2)").alias("amount"),
                F.lit(None).cast("string").alias("currency"),
                "ingestion_delay_seconds",
                "_ingested_at",
            )
        )

    if not frames:
        return None

    unified = frames[0]
    for frame in frames[1:]:
        unified = unified.unionByName(frame)
    return unified.withColumn("data_source", F.lit("kafka_streaming"))
