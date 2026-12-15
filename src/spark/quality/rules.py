"""Configurable data quality rules for CommercePulse Silver datasets."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ValidityRule:
    """Record-level SQL predicate that valid rows must satisfy."""

    name: str
    sql_expr: str
    reason: str
    severity: str = "error"  # "error" | "warning"


@dataclass(frozen=True)
class ForeignKeyRule:
    """Referential integrity check against a parent Silver dataset."""

    name: str
    column: str
    ref_dataset: str
    ref_column: str
    severity: str = "error"  # "error" | "warning"


@dataclass(frozen=True)
class DatasetQualityConfig:
    """Complete quality specification for a Silver dataset."""

    dataset_name: str
    required_columns: tuple[str, ...]
    expected_types: dict[str, str] = field(default_factory=dict)
    not_null_columns: tuple[str, ...] = ()
    primary_key_columns: tuple[str, ...] = ()
    allow_extra_columns: bool = True
    validity_rules: tuple[ValidityRule, ...] = ()
    foreign_keys: tuple[ForeignKeyRule, ...] = ()
    uniqueness_severity: str = "error"
    completeness_severity: str = "error"
    schema_severity: str = "error"


VALID_ORDER_STATUSES = (
    "'created','approved','invoiced','processing','shipped','delivered','unavailable','canceled'"
)

DEFAULT_BATCH_QUALITY_RULES: dict[str, DatasetQualityConfig] = {
    "customers": DatasetQualityConfig(
        dataset_name="customers",
        required_columns=(
            "customer_id",
            "customer_unique_id",
            "zip_code_prefix",
            "city",
            "state",
        ),
        expected_types={"customer_id": "string", "customer_unique_id": "string"},
        not_null_columns=("customer_id", "customer_unique_id"),
        primary_key_columns=("customer_id",),
        validity_rules=(
            ValidityRule(
                name="valid_state_code",
                sql_expr="state IS NULL OR length(state) = 2",
                reason="state must be 2 characters",
                severity="warning",
            ),
        ),
    ),
    "orders": DatasetQualityConfig(
        dataset_name="orders",
        required_columns=(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
        ),
        expected_types={"order_id": "string", "order_purchase_timestamp": "timestamp"},
        not_null_columns=("order_id", "customer_id", "order_status", "order_purchase_timestamp"),
        primary_key_columns=("order_id",),
        validity_rules=(
            ValidityRule(
                name="valid_order_status",
                sql_expr=f"order_status IN ({VALID_ORDER_STATUSES})",
                reason="order_status is not in allowed Olist status set",
                severity="error",
            ),
            ValidityRule(
                name="no_lifecycle_inversion",
                sql_expr="NOT coalesce(has_lifecycle_inversion, false)",
                reason="order_delivered_customer_date precedes order_purchase_timestamp",
                severity="warning",
            ),
        ),
        foreign_keys=(
            ForeignKeyRule(
                name="fk_orders_customer",
                column="customer_id",
                ref_dataset="customers",
                ref_column="customer_id",
                severity="error",
            ),
        ),
    ),
    "order_items": DatasetQualityConfig(
        dataset_name="order_items",
        required_columns=("order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"),
        expected_types={"order_item_id": "int", "price": "decimal", "freight_value": "decimal"},
        not_null_columns=("order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"),
        primary_key_columns=("order_id", "order_item_id"),
        validity_rules=(
            ValidityRule(
                name="positive_price",
                sql_expr="price > 0",
                reason="price must be > 0",
                severity="error",
            ),
            ValidityRule(
                name="non_negative_freight",
                sql_expr="freight_value >= 0",
                reason="freight_value must be >= 0",
                severity="error",
            ),
        ),
        foreign_keys=(
            ForeignKeyRule(
                name="fk_order_items_order",
                column="order_id",
                ref_dataset="orders",
                ref_column="order_id",
                severity="error",
            ),
            ForeignKeyRule(
                name="fk_order_items_product",
                column="product_id",
                ref_dataset="products",
                ref_column="product_id",
                severity="error",
            ),
            ForeignKeyRule(
                name="fk_order_items_seller",
                column="seller_id",
                ref_dataset="sellers",
                ref_column="seller_id",
                severity="error",
            ),
        ),
    ),
    "order_payments": DatasetQualityConfig(
        dataset_name="order_payments",
        required_columns=("order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"),
        expected_types={"payment_sequential": "int", "payment_value": "decimal"},
        not_null_columns=("order_id", "payment_sequential", "payment_type", "payment_value"),
        primary_key_columns=("order_id", "payment_sequential"),
        validity_rules=(
            ValidityRule(
                name="non_negative_payment_value",
                sql_expr="payment_value >= 0",
                reason="payment_value must be >= 0",
                severity="error",
            ),
            ValidityRule(
                name="known_payment_type",
                sql_expr="payment_type IN ('credit_card','boleto','voucher','debit_card','not_defined')",
                reason="unexpected payment_type",
                severity="warning",
            ),
        ),
        foreign_keys=(
            ForeignKeyRule(
                name="fk_order_payments_order",
                column="order_id",
                ref_dataset="orders",
                ref_column="order_id",
                severity="error",
            ),
        ),
    ),
    "order_reviews": DatasetQualityConfig(
        dataset_name="order_reviews",
        required_columns=("review_id", "order_id", "review_score"),
        expected_types={"review_score": "int"},
        not_null_columns=("review_id", "order_id", "review_score"),
        primary_key_columns=("review_id", "order_id"),
        validity_rules=(
            ValidityRule(
                name="valid_review_score",
                sql_expr="review_score BETWEEN 1 AND 5",
                reason="review_score must be between 1 and 5",
                severity="error",
            ),
        ),
    ),
    "products": DatasetQualityConfig(
        dataset_name="products",
        required_columns=("product_id", "category_name"),
        expected_types={"product_id": "string"},
        not_null_columns=("product_id",),
        primary_key_columns=("product_id",),
        validity_rules=(
            ValidityRule(
                name="non_negative_weight",
                sql_expr="product_weight_g IS NULL OR product_weight_g >= 0",
                reason="product_weight_g must be >= 0",
                severity="error",
            ),
        ),
    ),
    "sellers": DatasetQualityConfig(
        dataset_name="sellers",
        required_columns=("seller_id", "zip_code_prefix", "city", "state"),
        expected_types={"seller_id": "string"},
        not_null_columns=("seller_id",),
        primary_key_columns=("seller_id",),
    ),
    "geolocation": DatasetQualityConfig(
        dataset_name="geolocation",
        required_columns=("zip_code_prefix", "latitude", "longitude"),
        expected_types={"latitude": "double", "longitude": "double"},
        not_null_columns=("zip_code_prefix", "latitude", "longitude"),
        primary_key_columns=(),
        validity_rules=(
            ValidityRule(
                name="valid_latitude",
                sql_expr="latitude BETWEEN -90.0 AND 90.0",
                reason="latitude outside [-90, 90]",
                severity="error",
            ),
            ValidityRule(
                name="valid_longitude",
                sql_expr="longitude BETWEEN -180.0 AND 180.0",
                reason="longitude outside [-180, 180]",
                severity="error",
            ),
            ValidityRule(
                name="brazil_bbox_warning",
                sql_expr="coalesce(is_within_brazil_bbox, true)",
                reason="coordinates outside Brazil bounding box",
                severity="warning",
            ),
        ),
    ),
    "product_categories": DatasetQualityConfig(
        dataset_name="product_categories",
        required_columns=("category_name", "category_name_en"),
        expected_types={"category_name": "string", "category_name_en": "string"},
        not_null_columns=("category_name", "category_name_en"),
        primary_key_columns=("category_name",),
    ),
}


def _streaming_config(domain: str, extra_rules: tuple[ValidityRule, ...] = ()) -> DatasetQualityConfig:
    return DatasetQualityConfig(
        dataset_name=f"streaming_{domain}",
        required_columns=("event_id", "event_type", "event_version", "event_timestamp", "producer"),
        expected_types={"event_id": "string", "event_timestamp": "timestamp"},
        not_null_columns=("event_id", "event_type", "event_version", "event_timestamp"),
        primary_key_columns=("event_id",),
        validity_rules=(
            ValidityRule(
                name="valid_event_timestamp",
                sql_expr="event_timestamp IS NOT NULL",
                reason="event_timestamp must be valid non-null timestamp",
                severity="error",
            ),
        )
        + extra_rules,
    )


DEFAULT_STREAMING_QUALITY_RULES: dict[str, DatasetQualityConfig] = {
    "orders": _streaming_config(
        "orders",
        (
            ValidityRule(
                name="non_negative_order_total",
                sql_expr="total_amount IS NULL OR total_amount >= 0",
                reason="streaming order total_amount must be >= 0",
                severity="error",
            ),
        ),
    ),
    "payments": _streaming_config(
        "payments",
        (
            ValidityRule(
                name="non_negative_payment_value",
                sql_expr="payment_value IS NULL OR payment_value >= 0",
                reason="streaming payment_value must be >= 0",
                severity="error",
            ),
        ),
    ),
    "inventory": _streaming_config("inventory"),
    "customer_events": _streaming_config("customer_events"),
}
