# CommercePulse — M3.2 Kafka Topics & Event Schema Design

> **Broker:** Apache Kafka 3.9.0 (KRaft mode, `localhost:9092` external / `kafka:29092` internal)  
> **Topic Utility:** [topics.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/topics.py)  
> **Event Schemas:** [schemas.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/schemas.py)  
> **Validator:** [validator.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/validator.py)

---

## 1. Topic Architecture & Retention Policy

Automatic topic creation is disabled (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`). All 5 topics are created explicitly and idempotently via `python -m src.streaming.topics` with **7-day retention** (`retention.ms=604800000`) and **`cleanup.policy=delete`**:

| Topic | Partitions | Replication Factor | Partition Key | Retention | Cleanup Policy | Purpose |
| --- | ---: | ---: | --- | --- | --- | --- |
| `commerce.orders` | 3 | 1 | `order_id` | 7 days | `delete` | Order lifecycle events |
| `commerce.payments` | 3 | 1 | `order_id` | 7 days | `delete` | Payment lifecycle events |
| `commerce.inventory` | 3 | 1 | `product_id` | 7 days | `delete` | Product stock & reservation events |
| `commerce.customer_events` | 3 | 1 | `customer_id` | 7 days | `delete` | Storefront browsing & cart events |
| `commerce.dlq` | 1 | 1 | `original event_id` | 7 days | `delete` | Malformed / failed event dead-letter queue |

---

## 2. Partitioning Strategy

Kafka guarantees strict ordering **only within a single partition of a single topic** (no cross-topic ordering guarantees exist):
- **`commerce.orders` (`order_id`):** Guarantees that `order_created → order_shipped → order_delivered` (or `order_cancelled`) for the same order land on the same partition in emission order.
- **`commerce.payments` (`order_id`):** Keeps all split/sequential payments (`payment_sequential = 1..N`) and retries/refunds for an order co-located on one partition.
- **`commerce.inventory` (`product_id`):** Serializes stock increments, decrements, and reservations per product SKU to avoid race conditions when computing available inventory.
- **`commerce.customer_events` (`customer_id`):** Groups a customer's session journey (`product_viewed → product_added_to_cart → checkout_started`) onto one partition for sessionization.
- **`commerce.dlq` (`event_id`):** Single-partition audit log keyed by the original `event_id` (or `None` if missing).

---

## 3. Common JSON Event Envelope & Schema Versioning

Every message uses UTF-8 JSON wrapped in a strict `EventEnvelope` (`extra="forbid"`):

| Field | Type | Rules |
| --- | --- | --- |
| `event_id` | `UUID` (string) | Globally unique UUIDv4 per event. |
| `event_type` | `string` | One of the 14 registered domain event types. |
| `event_version` | `string` (`X.Y`) | Explicit schema version (currently `"1.0"`). |
| `event_timestamp` | `string` (ISO-8601 UTC) | Must include explicit UTC timezone (`Z` or `+00:00`). |
| `producer` | `string` | Non-empty identifier of the emitting service/simulator. |
| `data` | `object` | Validated against the registered `(event_type, event_version)` model. |

**Monetary Precision:** All currency amounts (`total_amount`, `unit_price`, `freight_value`, `payment_value`, `refund_amount`, `cart_total`) are represented in JSON as **string-encoded fixed-point decimals** (e.g. `"149.90"`) with an explicit 3-letter `currency` (`"BRL"`). Raw JSON `float` values are rejected by the validator to prevent IEEE-754 floating-point drift.

**Versioning Strategy:** `(event_type, event_version)` keys map to explicit Pydantic models in `EVENT_SCHEMA_REGISTRY`. Backward-compatible additions increment minor versions (`1.1`); breaking changes increment major versions (`2.0`) while retaining prior validators during transition.

---

## 4. Domain Event Schemas (`v1.0`, Aligned with Olist Relational Schema)

- **Orders (`commerce.orders`):**
  - `order_created`: requires `order_id`, `customer_id`, `order_status` (`created`|`approved`), non-empty `items[]` (`order_item_id`, `product_id`, `seller_id`, `unit_price`, `freight_value`), `total_amount`, `currency`; optional `estimated_delivery_date`, `customer_state`. *(Preserves Olist's `order_items.seller_id` relationship rather than placing `seller_id` on the order header.)*
  - `order_cancelled`: requires `order_id`, `customer_id`, `order_status='canceled'`, `cancelled_at`; optional `cancellation_reason`, `cancelled_by`.
  - `order_shipped`: requires `order_id`, `customer_id`, `order_status='shipped'`, `shipped_at`; optional `carrier_name`, `tracking_code`, `estimated_delivery_date`.
  - `order_delivered`: requires `order_id`, `customer_id`, `order_status='delivered'`, `delivered_at`; optional `delivery_note`, `is_late`.
- **Payments (`commerce.payments`):**
  - `payment_initiated`: requires `order_id`, `payment_sequential` (`>=1`), `payment_type`, `payment_installments` (`>=0`), `payment_value`, `currency`; optional `customer_id`.
  - `payment_completed`: adds `completed_at`; optional `transaction_id`.
  - `payment_failed`: requires `order_id`, `payment_sequential`, `payment_type`, `payment_value`, `currency`, `failed_at`, `failure_reason`; optional `error_code`, `retryable`.
  - `payment_refunded`: requires `order_id`, `payment_sequential`, `payment_type`, `refund_amount` (`>0`), `currency`, `refunded_at`; optional `refund_reason`, `refund_id`.
- **Inventory (`commerce.inventory`):**
  - `stock_increased` / `stock_decreased`: requires `product_id`, `quantity_delta` (`>0`), `new_stock_level` (`>=0`); optional `seller_id`, `warehouse_id` / `order_id`, `reason`.
  - `stock_reserved`: requires `product_id`, `order_id`, `quantity_reserved` (`>0`), `available_stock_after` (`>=0`); optional `seller_id`, `reservation_expires_at`.
- **Customer Events (`commerce.customer_events`):**
  - `product_viewed`: requires `customer_id`, `product_id`; optional `category_name`, `session_id`, `referrer`.
  - `product_added_to_cart`: requires `customer_id`, `product_id`, `quantity` (`>0`), `unit_price` (`>0`), `currency`; optional `seller_id`, `session_id`.
  - `checkout_started`: requires `customer_id`, `cart_item_count` (`>0`), `cart_total`, `currency`; optional `session_id`, `product_ids`.

---

## 5. Example Events

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "order_created",
  "event_version": "1.0",
  "event_timestamp": "2026-12-15T10:00:00Z",
  "producer": "commercepulse-order-simulator",
  "data": {
    "order_id": "e481f51cbdc54678b7cc49136f2d6af7",
    "customer_id": "9ef432eb6251297304e76186b10a928d",
    "order_status": "created",
    "items": [
      {
        "order_item_id": 1,
        "product_id": "87285b34884572647811a353c7ac498a",
        "seller_id": "3504c0cb71d7fa48d967e0e4c94d59d9",
        "unit_price": "29.99",
        "freight_value": "8.72"
      }
    ],
    "total_amount": "38.71",
    "currency": "BRL"
  }
}
```

---

## 6. Commands to Create, List, and Inspect Kafka Topics

```bash
# Create all 5 topics idempotently
python -m src.streaming.topics

# List topics on the broker
docker exec commercepulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list

# Describe partitions, leaders, and retention/cleanup overrides
docker exec commercepulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe
```
