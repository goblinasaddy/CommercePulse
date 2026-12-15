# CommercePulse — M4.3 PySpark Silver Transformations

> **Modules:** `src/spark/silver/` ([common.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/silver/common.py), [batch_transforms.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/silver/batch_transforms.py), [streaming_transforms.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/silver/streaming_transforms.py), [writer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/silver/writer.py))  
> **Runner:** [run_silver_m43.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/run_silver_m43.py)

---

## 1. Transformation Rules

- **Historical Olist Tables (9 tables):**
  - Identifiers (`order_id`, `customer_id`, `product_id`, `seller_id`, `review_id`) validated as 32-char lowercase hex.
  - Strings trimmed and whitespace-collapsed (`clean_string`); empty strings normalized to `NULL`.
  - Postal prefixes left-padded to 5 digits (`normalize_zip_prefix`); states uppercased to 2-letter UF codes.
  - Monetary amounts (`price`, `freight_value`, `payment_value`) cast to `DECIMAL(10, 2)` with `item_total_amount = price + freight_value`.
  - Domain anomalies are **flagged, not dropped**: `orders.has_lifecycle_inversion`, `products.is_zero_weight`, `geolocation.is_within_brazil_bbox`, and nullable fields (`products.category_name`, `order_reviews.review_comment_*`, `orders` intermediate timestamps) are preserved.
- **Streaming Domains (4 domains: `orders`, `payments`, `inventory`, `customer_events`):**
  - Deduplicated by `event_id` (keeping latest `_ingested_at`).
  - JSON `data` parsed into typed domain columns (`order_id`, `customer_id`, `product_id`, `total_amount`, `payment_value`, `quantity_delta`, `stock_level_after`, `cart_total`) while preserving `raw_payload`, `event_id`, `event_timestamp`, and Kafka metadata.
  - Late-arriving events tracked via `event_date` and `ingestion_delay_seconds`.

---

## 2. Silver Output Layout & Execution

```bash
docker exec commercepulse-spark /opt/spark/bin/spark-submit /opt/commercepulse/src/spark/run_silver_m43.py
python -m pytest tests/test_m4_silver_transforms.py -v
```
