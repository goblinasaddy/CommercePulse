# CommercePulse M4.7 — Silver Data Modeling and Integration

## 1. Historical Silver Entity Relationships

```
customers (PK: customer_id)
    └──< orders (PK: order_id, FK: customer_id)
            ├──< order_items (PK: order_id, order_item_id, FK: product_id -> products, seller_id -> sellers)
            ├──< order_payments (PK: order_id, payment_sequential)
            └──< order_reviews (PK: review_id, order_id)

products (PK: product_id, FK: category_name -> product_categories)
sellers (PK: seller_id)
geolocation (PK: zip_code_prefix)
```

## 2. Integrated Silver Datasets (`src/spark/silver/modeling.py`)

- **`build_silver_orders_enriched`**: Preserves `orders` grain (`order_id`) with zero fan-out by pre-aggregating `order_payments` and `order_reviews` before left-joining `customers`. Flags `has_unmatched_customer` and stamps `data_source = "olist_batch"`.
- **`build_silver_order_items_enriched`**: Preserves `order_items` grain (`order_id, order_item_id`), joining `orders`, `products`, `product_categories`, and `sellers`. Flags `has_unmatched_order` and `has_unmatched_seller`.
- **`build_silver_unified_streaming_events`**: Unions all 4 Kafka streaming Silver domains into a single schema-aligned event stream stamped with `data_source = "kafka_streaming"`, keeping simulated streaming events strictly separated from historical Olist transactions.
- **`audit_silver_relationships`**: Reports child row counts, unmatched foreign keys, and duplicate parent keys across all 7 Olist relationships.

## 3. Verification

Verified via `tests/test_m4_silver_model.py` (`src/spark/run_modeling_m47_validation.py`) against live MinIO Bronze data.
