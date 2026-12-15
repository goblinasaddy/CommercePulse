# CommercePulse — Post-Ingestion Data Validation Report

> **Target Database:** PostgreSQL 17 (`commercepulse`, schema `olist`)  
> **Validation Script:** [validate_data.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/scripts/validate_data.py)  
> **Execution Result:** `43` checks executed — **30 PASS**, **13 WARN** (known source-data quality anomalies preserved intact), **0 FAIL**

---

## 1. Executive Summary

All 9 Olist CSV datasets were validated in PostgreSQL after historical ingestion:
- **Zero Rejected Records:** Every row in all 7 1:1 tables (`customers`, `sellers`, `products`, `orders`, `order_items`, `order_payments`, `order_reviews`) matched CSV row counts with `diff = 0`.
- **Complete Reference Coverage:** `olist.product_categories` holds `73` rows (`71` translated + `2` untranslated categories seeded from `products`), and `olist.geolocation` accounts for all `1,000,163` raw coordinate samples aggregated into `19,015` unique `zip_code_prefix` centroids.
- **100% Structural Integrity:** `0` duplicate primary keys, `0` foreign-key orphan rows, `0` exact full-row duplicates, and strict `1:1` order-to-customer parity.
- **Preserved Source Anomalies:** `13` data-quality warnings reflect real anomalies in the Olist source data (missing lifecycle timestamps, timestamp inversions, soft-link zip gaps, payment-vs-order discrepancies, etc.) that were intentionally preserved rather than silently altered or deleted.

---

## 2. CSV vs. PostgreSQL Row Counts & Rejected Records

| Target Table | Source CSV | CSV Rows | PostgreSQL Rows | Rejected / Diff | Status |
| --- | --- | ---: | ---: | ---: | --- |
| `olist.customers` | `olist_customers_dataset.csv` | 99,441 | 99,441 | 0 | **PASS** |
| `olist.sellers` | `olist_sellers_dataset.csv` | 3,095 | 3,095 | 0 | **PASS** |
| `olist.products` | `olist_products_dataset.csv` | 32,951 | 32,951 | 0 | **PASS** |
| `olist.orders` | `olist_orders_dataset.csv` | 99,441 | 99,441 | 0 | **PASS** |
| `olist.order_items` | `olist_order_items_dataset.csv` | 112,650 | 112,650 | 0 | **PASS** |
| `olist.order_payments` | `olist_order_payments_dataset.csv` | 103,886 | 103,886 | 0 | **PASS** |
| `olist.order_reviews` | `olist_order_reviews_dataset.csv` | 99,224 | 99,224 | 0 | **PASS** |
| `olist.product_categories` | `product_category_name_translation.csv` (+ `products`) | 71 (+2) | 73 | 0 | **PASS** |
| `olist.geolocation` | `olist_geolocation_dataset.csv` (deduplicated) | 1,000,163 | 19,015 | 0 (`SUM(coordinate_sample_count) = 1,000,163`) | **PASS** |

---

## 3. Primary Key, Foreign Key & Duplicate Checks

### 3.1 Primary-Key Uniqueness (`9 / 9 PASS`)
All 9 tables returned `duplicate_pk_groups = 0`:
- `olist.product_categories (category_name)` — PASS
- `olist.geolocation (zip_code_prefix)` — PASS
- `olist.customers (customer_id)` — PASS
- `olist.sellers (seller_id)` — PASS
- `olist.products (product_id)` — PASS
- `olist.orders (order_id)` — PASS
- `olist.order_items (order_id, order_item_id)` — PASS
- `olist.order_payments (order_id, payment_sequential)` — PASS
- `olist.order_reviews (review_id, order_id)` — PASS

### 3.2 Foreign-Key Integrity (`7 PASS`, `2 WARN` soft links)
| Relationship | Orphan Rows | Status | Notes |
| --- | ---: | --- | --- |
| `orders.customer_id -> customers.customer_id` | 0 | **PASS** | Strict 1:1 enforced. |
| `order_items.order_id -> orders.order_id` | 0 | **PASS** | — |
| `order_items.product_id -> products.product_id` | 0 | **PASS** | — |
| `order_items.seller_id -> sellers.seller_id` | 0 | **PASS** | — |
| `order_payments.order_id -> orders.order_id` | 0 | **PASS** | — |
| `order_reviews.order_id -> orders.order_id` | 0 | **PASS** | — |
| `products.category_name -> product_categories.category_name` | 0 | **PASS** | Non-null categories 100% matched. |
| `customers.zip_code_prefix -> geolocation.zip_code_prefix` | 278 rows (157 prefixes) | **WARN** | Expected soft-link gap; prefixes absent from raw geolocation CSV. |
| `sellers.zip_code_prefix -> geolocation.zip_code_prefix` | 7 rows (7 prefixes) | **WARN** | Expected soft-link gap; prefixes absent from raw geolocation CSV. |

### 3.3 Duplicate & Cardinality Checks (`2 / 2 PASS`)
- **Exact Full-Row Duplicates:** `0` duplicate groups across all 9 PostgreSQL tables (`olist.geolocation` was deduplicated from `1,000,163` raw rows to `19,015` unique zip prefixes during ingestion).
- **Expected Multi-Entity Cardinalities:** `2,997` repeat buyers (`customer_unique_id` with `> 1` `customer_id`), `789` `review_id`s spanning multiple `order_id`s, and `547` `order_id`s with multiple reviews.

---

## 4. Failed Checks

**None (`0 FAIL`).** All structural, type, uniqueness, and referential-integrity validations passed.

---

## 5. Identified Issues & Warnings (`13 WARN`)

All warnings below represent verified anomalies present in the original Olist CSV files. They were **not** silently modified or deleted so downstream analytical pipelines can apply explicit business rules.

| Category | Check | Observed Metric | Impact & Downstream Recommendation |
| --- | --- | --- | --- |
| Nulls & Completeness | Delivered orders missing lifecycle timestamps | `missing_approved=14`, `missing_carrier=2`, `missing_delivered=8` | Exclude or impute when computing approval/delivery lead times for `delivered` orders. |
| Nulls & Completeness | Canceled orders with delivery timestamp | `canceled_with_delivered_date=6` | Filter by `order_status = 'delivered'` (not solely `order_delivered_customer_date IS NOT NULL`) in fulfillment KPIs. |
| Nulls & Completeness | Products missing category or dimensions | `missing_category=610`, `missing_dimensions=2` | Map `NULL` category to `'uncategorized'` in BI marts. |
| Nulls & Completeness | Untranslated product categories | `untranslated_categories=2` (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) | Backfill English labels in analytical dimension tables. |
| Date & Numeric | Order lifecycle timestamp inversions | `carrier<approved=1,359`, `carrier<purchase=166`, `customer<carrier=23` | Clamp or flag negative stage durations in SLA/lead-time marts. |
| Date & Numeric | Outlier future `shipping_limit_date` | `rows_ge_2019=4` (year 2020 on 2017 orders) | Flag outlier seller SLAs in fulfillment analytics. |
| Date & Numeric | Payment edge values | `zero_value=9`, `zero_installments=2`, `not_defined=3` | Exclude `not_defined` / `0.00` rows or handle `0` installments in AOV/installment metrics. |
| Date & Numeric | Zero-weight products | `zero_weight_products=4` | Treat `0` weight as missing when modeling shipping weight. |
| Date & Numeric | Geolocation centroids outside Brazil | `out_of_brazil_zip_prefixes=4` (`18243`, `78131`, `83252`, `95130`) | Exclude or re-geocode before distance/map visualizations. |
| Order Relationships | Orders without items or payments | `orders_without_items=775`, `orders_without_payments=1` | Account for `775` non-item orders (mostly `unavailable`/`canceled`) and `1` delivered order missing payment (`bfbd0f9bdef84302105ad712db648a6c`). |
| Order Relationships | Order item+freight vs. payment reconciliation | `matched_orders=98,665`, `within_0.01=98,362`, `diff>0.01=303`, `diff>1.00=249` | Distinguish gross merchandise value (`price + freight_value`) from collected payment (`payment_value`, which can include installment interest or voucher adjustments). |

### Passed Date, Numeric & Relationship Checks
- `order_reviews.review_answer_timestamp >= review_creation_date`: **PASS** (`0` violations).
- `order_items.price > 0` and `freight_value >= 0`: **PASS** (`0` invalid rows; `383` free-freight items).
- `orders <-> customers` 1:1 parity: **PASS** (`0` duplicate `customer_id`s in `orders`, `0` customers without an order).

---

## 6. How to Re-Run Validation

```bash
python scripts/validate_data.py
```

Optional JSON export:
```bash
python scripts/validate_data.py --json-out logs/validation_results.json
```
