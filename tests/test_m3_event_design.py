"""Unit and topic-configuration tests for CommercePulse M3.2 event design."""

from __future__ import annotations

import uuid
from unittest.mock import MagicMock

import pytest

from src.streaming.topics import COMMERCE_TOPICS, SEVEN_DAYS_MS, TOPIC_MAP, ensure_topics
from src.streaming.validator import (
    EventValidationError,
    get_partition_key,
    get_topic_for_event_type,
    validate_event,
    validate_event_safe,
)


def _base_envelope(event_type: str, data: dict, **overrides) -> dict:
    env = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_version": "1.0",
        "event_timestamp": "2026-12-15T10:00:00Z",
        "producer": "commercepulse-test-suite",
        "data": data,
    }
    env.update(overrides)
    return env


# ---------------------------------------------------------------------------
# 1. Valid event envelopes across all 4 domains
# ---------------------------------------------------------------------------
def test_valid_order_payment_inventory_customer_events():
    order_ev = validate_event(
        _base_envelope(
            "order_created",
            {
                "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
                "customer_id": "9ef432eb6251297304e76186b10a928d",
                "order_status": "created",
                "items": [
                    {
                        "order_item_id": 1,
                        "product_id": "87285b34884572647811a353c7ac498a",
                        "seller_id": "3504c0cb71d7fa48d967e0e4c94d59d9",
                        "unit_price": "29.99",
                        "freight_value": "8.72",
                    }
                ],
                "total_amount": "38.71",
                "currency": "BRL",
            },
        )
    )
    assert order_ev.data["total_amount"] == "38.71"
    assert get_topic_for_event_type(order_ev.event_type) == "commerce.orders"
    assert get_partition_key(order_ev) == "e481f51cbdc54678b7cc49136f2d6af7"

    pay_ev = validate_event(
        _base_envelope(
            "payment_completed",
            {
                "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
                "payment_sequential": 1,
                "payment_type": "credit_card",
                "payment_installments": 3,
                "payment_value": "38.71",
                "currency": "BRL",
                "completed_at": "2026-12-15T10:00:05Z",
            },
        )
    )
    assert get_topic_for_event_type(pay_ev.event_type) == "commerce.payments"
    assert get_partition_key(pay_ev) == "e481f51cbdc54678b7cc49136f2d6af7"

    inv_ev = validate_event(
        _base_envelope(
            "stock_reserved",
            {
                "product_id": "87285b34884572647811a353c7ac498a",
                "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
                "quantity_reserved": 1,
                "available_stock_after": 19,
            },
        )
    )
    assert get_topic_for_event_type(inv_ev.event_type) == "commerce.inventory"
    assert get_partition_key(inv_ev) == "87285b34884572647811a353c7ac498a"

    cust_ev = validate_event(
        _base_envelope(
            "product_added_to_cart",
            {
                "customer_id": "9ef432eb6251297304e76186b10a928d",
                "product_id": "87285b34884572647811a353c7ac498a",
                "quantity": 1,
                "unit_price": "29.99",
                "currency": "BRL",
            },
        )
    )
    assert get_topic_for_event_type(cust_ev.event_type) == "commerce.customer_events"
    assert get_partition_key(cust_ev) == "9ef432eb6251297304e76186b10a928d"


# ---------------------------------------------------------------------------
# 2. Invalid envelope & payload validation tests
# ---------------------------------------------------------------------------
def test_missing_required_envelope_fields():
    bad = _base_envelope("product_viewed", {"customer_id": "c1", "product_id": "p1"})
    del bad["producer"]
    with pytest.raises(EventValidationError, match="producer"):
        validate_event(bad)


def test_invalid_event_id_uuid():
    bad = _base_envelope(
        "product_viewed",
        {"customer_id": "c1", "product_id": "p1"},
        event_id="not-a-valid-uuid",
    )
    with pytest.raises(EventValidationError, match="event_id"):
        validate_event(bad)


def test_invalid_and_naive_timestamps_rejected():
    naive = _base_envelope(
        "product_viewed",
        {"customer_id": "c1", "product_id": "p1"},
        event_timestamp="2026-12-15 10:00:00",
    )
    with pytest.raises(EventValidationError, match="UTC"):
        validate_event(naive)

    malformed = _base_envelope(
        "product_viewed",
        {"customer_id": "c1", "product_id": "p1"},
        event_timestamp="invalid-date",
    )
    with pytest.raises(EventValidationError, match="event_timestamp"):
        validate_event(malformed)


def test_unknown_event_type_and_version():
    unknown_type = _base_envelope("order_returned", {"order_id": "o1"})
    with pytest.raises(EventValidationError, match="Unsupported event_type"):
        validate_event(unknown_type)

    unknown_ver = _base_envelope(
        "product_viewed", {"customer_id": "c1", "product_id": "p1"}, event_version="9.9"
    )
    with pytest.raises(EventValidationError, match="Unsupported event_version"):
        validate_event(unknown_ver)


def test_invalid_domain_payloads_and_float_money_rejected():
    # Float monetary value rejected to prevent IEEE-754 drift
    float_pay = _base_envelope(
        "payment_initiated",
        {
            "order_id": "o1",
            "payment_sequential": 1,
            "payment_type": "credit_card",
            "payment_installments": 1,
            "payment_value": 19.99,
            "currency": "BRL",
        },
    )
    with pytest.raises(EventValidationError, match="string-encoded decimals"):
        validate_event(float_pay)

    # Empty order items rejected
    empty_order = _base_envelope(
        "order_created",
        {
            "order_id": "o1",
            "customer_id": "c1",
            "items": [],
            "total_amount": "0.00",
        },
    )
    with pytest.raises(EventValidationError):
        validate_event(empty_order)

    # Safe validation routes invalid payload to DLQ structure
    outcome = validate_event_safe(float_pay)
    assert outcome.is_valid is False
    assert outcome.dlq_payload is not None
    assert outcome.dlq_payload["original_event_id"] == float_pay["event_id"]


# ---------------------------------------------------------------------------
# 3. Topic configuration & reproducible creation tests
# ---------------------------------------------------------------------------
def test_topic_configuration_specifications():
    assert set(TOPIC_MAP.keys()) == {
        "commerce.orders",
        "commerce.payments",
        "commerce.inventory",
        "commerce.customer_events",
        "commerce.dlq",
    }
    for topic in COMMERCE_TOPICS:
        expected_parts = 1 if topic.name == "commerce.dlq" else 3
        assert topic.partitions == expected_parts
        assert topic.replication_factor == 1
        assert topic.configs["retention.ms"] == SEVEN_DAYS_MS
        assert topic.configs["cleanup.policy"] == "delete"


def test_ensure_topics_is_idempotent(monkeypatch):
    fake_admin = MagicMock()
    meta1 = MagicMock()
    meta1.topics = {"__consumer_offsets": MagicMock()}
    meta2 = MagicMock()
    meta2.topics = {t.name: MagicMock() for t in COMMERCE_TOPICS}

    fake_admin.list_topics.side_effect = [meta1, meta2]
    fake_future = MagicMock()
    fake_future.result.return_value = None
    fake_admin.create_topics.return_value = {t.name: fake_future for t in COMMERCE_TOPICS}

    monkeypatch.setattr("src.streaming.topics.AdminClient", lambda cfg: fake_admin)

    first = ensure_topics("localhost:9092")
    assert all(status == "created" for status in first.values())
    fake_admin.create_topics.assert_called_once()

    second = ensure_topics("localhost:9092")
    assert all(status == "already_exists" for status in second.values())
    assert fake_admin.create_topics.call_count == 1
