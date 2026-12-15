# CommercePulse — M2 Final Reconciliation Audit Report

> **Audit Scope:** PostgreSQL (`olist.*`, `pipeline_meta.*`) vs. MinIO Bronze (`commercepulse-bronze`)  
> **Result:** **PASS — 100% Parity (`569,776` / `569,776` records, `0` duplicates, `0` quarantined/rejected)**

---

## 1. Root Cause of the 60-Record Difference

The 60-record difference between the initial extraction (`569,716`) and final PostgreSQL–MinIO parity (`569,776`) was **not caused by omitted or rejected records**. It was the direct, expected result of running the initial extraction with an upper timestamp cutoff (`--max-ts 2018-08-31T23:59:59Z`) to demonstrate incremental catch-up:

| Table | Run 1 (`eb223b00`, `--max-ts 2018-08-31T23:59:59Z`) | Records in PostgreSQL After `2018-08-31 23:59:59+00` | Filled by Run 2 (`dda0ae82`, Incremental Catch-Up) | Final MinIO Bronze Count |
| --- | ---: | ---: | ---: | ---: |
| `orders` | 99,421 | 20 | +20 (within 330 lookback+new) | **99,441** |
| `order_items` | 112,649 | 1 | +1 (within 670 lookback+new) | **112,650** |
| `order_payments` | 103,866 | 20 | +20 (within 343 lookback+new) | **103,886** |
| `order_reviews` | 99,205 | 19 | +19 (within 328 lookback+new) | **99,224** |
| **Subtotal (Incremental)** | **415,141** | **60** | **+60** | **415,201** |
| **5 Full-Load Dimensions** | **154,575** | — | — | **154,575** |
| **TOTAL** | **569,716** | **60** | **+60** | **569,776** |

---

## 2. Table-by-Table PostgreSQL vs. MinIO Parity & PK Uniqueness

| Table | Primary Key | PostgreSQL Rows | PG PK Dups | MinIO Parquet Files | MinIO Rows | MinIO PK Dups | Diff | Status |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `product_categories` | `(category_name)` | 73 | 0 | 1 | 73 | 0 | 0 | **PASS** |
| `geolocation` | `(zip_code_prefix)` | 19,015 | 0 | 1 | 19,015 | 0 | 0 | **PASS** |
| `customers` | `(customer_id)` | 99,441 | 0 | 1 | 99,441 | 0 | 0 | **PASS** |
| `sellers` | `(seller_id)` | 3,095 | 0 | 1 | 3,095 | 0 | 0 | **PASS** |
| `products` | `(product_id)` | 32,951 | 0 | 1 | 32,951 | 0 | 0 | **PASS** |
| `orders` | `(order_id)` | 99,441 | 0 | 632 | 99,441 | 0 | 0 | **PASS** |
| `order_items` | `(order_id, order_item_id)` | 112,650 | 0 | 614 | 112,650 | 0 | 0 | **PASS** |
| `order_payments` | `(order_id, payment_sequential)` | 103,886 | 0 | 631 | 103,886 | 0 | 0 | **PASS** |
| `order_reviews` | `(review_id, order_id)` | 99,224 | 0 | 632 | 99,224 | 0 | 0 | **PASS** |
| **TOTAL** | — | **569,776** | **0** | **2,514** | **569,776** | **0** | **0** | **PASS** |

- **Quarantine Objects in MinIO (`quarantine/`):** `0` objects (`0` rejected records across all runs).

---

## 3. Watermark State Consistency (`pipeline_meta.watermarks`)

All 4 incremental watermarks match the exact `MAX(order_purchase_timestamp)` and tie-breaker `MAX(order_id)` in PostgreSQL:

| Table | Strategy | Persisted Watermark (`watermark_ts`, `watermark_id`) | PostgreSQL `MAX` Match |
| --- | --- | --- | --- |
| `orders` | `incremental` | `2018-10-17 20:30:18+00:00`, `10a045cdf6a5650c21e9cfeb60384c16` | **Exact Match (`True`)** |
| `order_items` | `incremental` | `2018-09-03 12:06:57+00:00`, `54282e97f61c23b78330c15b154c867d` | **Exact Match (`True`)** |
| `order_payments` | `incremental` | `2018-10-17 20:30:18+00:00`, `10a045cdf6a5650c21e9cfeb60384c16` | **Exact Match (`True`)** |
| `order_reviews` | `incremental` | `2018-10-17 20:30:18+00:00`, `10a045cdf6a5650c21e9cfeb60384c16` | **Exact Match (`True`)** |
| 5 Dimension Tables | `full_load` | `NULL`, `NULL` | **Consistent** |

---

## 4. Idempotent Rerun Verification

- **Run 3 (`20e5ca56-efa6-4df9-a9d6-898a75e5a56e`, `--lookback-days 7`):** Re-extracted the 7-day lookback window (`2` orders, `129` order_items, `2` order_payments, `2` order_reviews) and merged into existing MinIO partitions.
- **Outcome:** Watermarks remained unchanged, `0` records were rejected, and post-rerun MinIO Bronze counts remained at `569,776` with **`0` primary-key duplicates** across all 9 tables.
