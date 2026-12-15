"""Versioned Pydantic v2 event envelope and domain payload schemas for CommercePulse."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _validate_monetary_decimal(value: Any, *, allow_zero: bool = True) -> Decimal:
    """Validate monetary amounts without IEEE-754 float precision loss.

    Rejects raw Python `float` and `bool` values; requires string-encoded decimals
    (e.g. "149.90") or `Decimal` / `int` with at most 2 decimal places.
    """
    if isinstance(value, (float, bool)):
        raise ValueError(
            "Monetary values must be string-encoded decimals (e.g. '149.90') or Decimal, not float."
        )
    try:
        dec = Decimal(str(value).strip()) if isinstance(value, str) else Decimal(value)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid monetary value: {value!r}") from exc

    if not dec.is_finite():
        raise ValueError("Monetary value must be finite.")
    if allow_zero and dec < Decimal("0"):
        raise ValueError("Monetary value must be >= 0.")
    if not allow_zero and dec <= Decimal("0"):
        raise ValueError("Monetary value must be > 0.")

    exponent = dec.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -2:
        raise ValueError("Monetary value cannot have more than 2 decimal places.")
    return dec.quantize(Decimal("0.01"))


def _parse_utc_timestamp(value: Any) -> datetime:
    if not isinstance(value, (str, datetime)):
        raise ValueError("Timestamp must be an ISO-8601 UTC string or datetime.")
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise ValueError("Timestamp cannot be empty.")
        # Normalize trailing Z to +00:00 for Python fromisoformat compatibility
        normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        try:
            dt = datetime.fromisoformat(normalized)
        except ValueError as exc:
            raise ValueError(f"Invalid ISO-8601 timestamp: {value!r}") from exc
    else:
        dt = value

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must include explicit UTC timezone ('Z' or '+00:00').")
    return dt.astimezone(timezone.utc)


NonNegativeMoney = Annotated[Decimal, "non_negative_money"]
PositiveMoney = Annotated[Decimal, "positive_money"]


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


# ----------------------------------------------------------------------------
# A. Orders Domain Payloads (Topic: commerce.orders, Partition Key: order_id)
# ----------------------------------------------------------------------------
class OrderLineItem(_StrictModel):
    order_item_id: int = Field(ge=1)
    product_id: str = Field(min_length=1, max_length=64)
    seller_id: str = Field(min_length=1, max_length=64)
    unit_price: Decimal
    freight_value: Decimal

    @field_validator("unit_price", mode="before")
    @classmethod
    def _check_unit_price(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=False)

    @field_validator("freight_value", mode="before")
    @classmethod
    def _check_freight(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=True)


class OrderCreatedData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64)
    order_status: Literal["created", "approved"] = "created"
    items: list[OrderLineItem] = Field(min_length=1)
    total_amount: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    estimated_delivery_date: date | None = None
    customer_state: str | None = Field(default=None, pattern=r"^[A-Z]{2}$")

    @field_validator("total_amount", mode="before")
    @classmethod
    def _check_total(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=True)


class OrderCancelledData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64)
    order_status: Literal["canceled"] = "canceled"
    cancelled_at: datetime
    cancellation_reason: str | None = Field(default=None, max_length=256)
    cancelled_by: Literal["customer", "seller", "system"] | None = None

    @field_validator("cancelled_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)


class OrderShippedData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64)
    order_status: Literal["shipped"] = "shipped"
    shipped_at: datetime
    carrier_name: str | None = Field(default=None, max_length=128)
    tracking_code: str | None = Field(default=None, max_length=64)
    estimated_delivery_date: date | None = None

    @field_validator("shipped_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)


class OrderDeliveredData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64)
    order_status: Literal["delivered"] = "delivered"
    delivered_at: datetime
    delivery_note: str | None = Field(default=None, max_length=256)
    is_late: bool | None = None

    @field_validator("delivered_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)


# ----------------------------------------------------------------------------
# B. Payments Domain Payloads (Topic: commerce.payments, Partition Key: order_id)
# ----------------------------------------------------------------------------
PaymentTypeLiteral = Literal["credit_card", "boleto", "voucher", "debit_card"]


class PaymentInitiatedData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    payment_sequential: int = Field(ge=1)
    payment_type: PaymentTypeLiteral
    payment_installments: int = Field(ge=0)
    payment_value: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    customer_id: str | None = Field(default=None, min_length=1, max_length=64)

    @field_validator("payment_value", mode="before")
    @classmethod
    def _check_val(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=True)


class PaymentCompletedData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    payment_sequential: int = Field(ge=1)
    payment_type: PaymentTypeLiteral
    payment_installments: int = Field(ge=0)
    payment_value: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    completed_at: datetime
    transaction_id: str | None = Field(default=None, max_length=64)

    @field_validator("payment_value", mode="before")
    @classmethod
    def _check_val(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=True)

    @field_validator("completed_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)


class PaymentFailedData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    payment_sequential: int = Field(ge=1)
    payment_type: PaymentTypeLiteral
    payment_value: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    failed_at: datetime
    failure_reason: str = Field(min_length=1, max_length=256)
    error_code: str | None = Field(default=None, max_length=64)
    retryable: bool | None = None

    @field_validator("payment_value", mode="before")
    @classmethod
    def _check_val(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=True)

    @field_validator("failed_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)


class PaymentRefundedData(_StrictModel):
    order_id: str = Field(min_length=1, max_length=64)
    payment_sequential: int = Field(ge=1)
    payment_type: PaymentTypeLiteral
    refund_amount: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    refunded_at: datetime
    refund_reason: str | None = Field(default=None, max_length=256)
    refund_id: str | None = Field(default=None, max_length=64)

    @field_validator("refund_amount", mode="before")
    @classmethod
    def _check_val(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=False)

    @field_validator("refunded_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)


# ----------------------------------------------------------------------------
# C. Inventory Domain Payloads (Topic: commerce.inventory, Key: product_id)
# ----------------------------------------------------------------------------
class StockIncreasedData(_StrictModel):
    product_id: str = Field(min_length=1, max_length=64)
    quantity_delta: int = Field(gt=0)
    new_stock_level: int = Field(ge=0)
    seller_id: str | None = Field(default=None, min_length=1, max_length=64)
    warehouse_id: str | None = Field(default=None, max_length=64)
    reason: str | None = Field(default=None, max_length=128)


class StockDecreasedData(_StrictModel):
    product_id: str = Field(min_length=1, max_length=64)
    quantity_delta: int = Field(gt=0)
    new_stock_level: int = Field(ge=0)
    seller_id: str | None = Field(default=None, min_length=1, max_length=64)
    order_id: str | None = Field(default=None, min_length=1, max_length=64)
    reason: str | None = Field(default=None, max_length=128)


class StockReservedData(_StrictModel):
    product_id: str = Field(min_length=1, max_length=64)
    order_id: str = Field(min_length=1, max_length=64)
    quantity_reserved: int = Field(gt=0)
    available_stock_after: int = Field(ge=0)
    seller_id: str | None = Field(default=None, min_length=1, max_length=64)
    reservation_expires_at: datetime | None = None

    @field_validator("reservation_expires_at", mode="before")
    @classmethod
    def _check_ts(cls, v: Any) -> datetime | None:
        return None if v is None else _parse_utc_timestamp(v)


# ----------------------------------------------------------------------------
# D. Customer Events Payloads (Topic: commerce.customer_events, Key: customer_id)
# ----------------------------------------------------------------------------
class ProductViewedData(_StrictModel):
    customer_id: str = Field(min_length=1, max_length=64)
    product_id: str = Field(min_length=1, max_length=64)
    category_name: str | None = Field(default=None, max_length=64)
    session_id: str | None = Field(default=None, max_length=64)
    referrer: str | None = Field(default=None, max_length=256)


class ProductAddedToCartData(_StrictModel):
    customer_id: str = Field(min_length=1, max_length=64)
    product_id: str = Field(min_length=1, max_length=64)
    quantity: int = Field(gt=0)
    unit_price: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    seller_id: str | None = Field(default=None, min_length=1, max_length=64)
    session_id: str | None = Field(default=None, max_length=64)

    @field_validator("unit_price", mode="before")
    @classmethod
    def _check_price(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=False)


class CheckoutStartedData(_StrictModel):
    customer_id: str = Field(min_length=1, max_length=64)
    cart_item_count: int = Field(gt=0)
    cart_total: Decimal
    currency: str = Field(default="BRL", pattern=r"^[A-Z]{3}$")
    session_id: str | None = Field(default=None, max_length=64)
    product_ids: list[str] | None = None

    @field_validator("cart_total", mode="before")
    @classmethod
    def _check_total(cls, v: Any) -> Decimal:
        return _validate_monetary_decimal(v, allow_zero=True)


# ----------------------------------------------------------------------------
# Schema Registry & Common Event Envelope
# ----------------------------------------------------------------------------
EVENT_SCHEMA_REGISTRY: dict[tuple[str, str], tuple[type[BaseModel], str, str]] = {
    # (event_type, event_version) -> (PayloadModel, topic_name, partition_key_field)
    ("order_created", "1.0"): (OrderCreatedData, "commerce.orders", "order_id"),
    ("order_cancelled", "1.0"): (OrderCancelledData, "commerce.orders", "order_id"),
    ("order_shipped", "1.0"): (OrderShippedData, "commerce.orders", "order_id"),
    ("order_delivered", "1.0"): (OrderDeliveredData, "commerce.orders", "order_id"),
    ("payment_initiated", "1.0"): (PaymentInitiatedData, "commerce.payments", "order_id"),
    ("payment_completed", "1.0"): (PaymentCompletedData, "commerce.payments", "order_id"),
    ("payment_failed", "1.0"): (PaymentFailedData, "commerce.payments", "order_id"),
    ("payment_refunded", "1.0"): (PaymentRefundedData, "commerce.payments", "order_id"),
    ("stock_increased", "1.0"): (StockIncreasedData, "commerce.inventory", "product_id"),
    ("stock_decreased", "1.0"): (StockDecreasedData, "commerce.inventory", "product_id"),
    ("stock_reserved", "1.0"): (StockReservedData, "commerce.inventory", "product_id"),
    ("product_viewed", "1.0"): (ProductViewedData, "commerce.customer_events", "customer_id"),
    ("product_added_to_cart", "1.0"): (ProductAddedToCartData, "commerce.customer_events", "customer_id"),
    ("checkout_started", "1.0"): (CheckoutStartedData, "commerce.customer_events", "customer_id"),
}

SUPPORTED_EVENT_TYPES: frozenset[str] = frozenset(et for et, _ in EVENT_SCHEMA_REGISTRY)


class EventEnvelope(_StrictModel):
    """Common JSON event envelope wrapping every CommercePulse domain event."""

    event_id: UUID
    event_type: str = Field(min_length=1, max_length=64)
    event_version: str = Field(pattern=r"^\d+\.\d+$")
    event_timestamp: datetime
    producer: str = Field(min_length=1, max_length=128)
    data: dict[str, Any]

    @field_validator("event_timestamp", mode="before")
    @classmethod
    def _check_event_ts(cls, v: Any) -> datetime:
        return _parse_utc_timestamp(v)

    @model_validator(mode="after")
    def _validate_domain_payload(self) -> "EventEnvelope":
        if self.event_type not in SUPPORTED_EVENT_TYPES:
            raise ValueError(
                f"Unsupported event_type '{self.event_type}'. "
                f"Supported types: {sorted(SUPPORTED_EVENT_TYPES)}"
            )
        spec = EVENT_SCHEMA_REGISTRY.get((self.event_type, self.event_version))
        if spec is None:
            supported_versions = sorted(
                ver for et, ver in EVENT_SCHEMA_REGISTRY if et == self.event_type
            )
            raise ValueError(
                f"Unsupported event_version '{self.event_version}' for '{self.event_type}'. "
                f"Supported versions: {supported_versions}"
            )
        model_cls, _, _ = spec
        validated = model_cls.model_validate(self.data)
        self.data = validated.model_dump(mode="json")
        return self

    def to_json(self) -> str:
        """Serialize the validated envelope to a UTF-8 JSON string."""
        return self.model_dump_json()
