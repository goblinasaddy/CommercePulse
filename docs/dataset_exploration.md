# Olist Brazilian E-Commerce Dataset Exploration Report

> **Source Directory:** `data/raw/olist/`  
> **Scope:** Initial schema, key, relationship, timestamp, duplicate, and data quality profiling across all 9 CSV files using Python (3.13.3) and Pandas (2.3.0).

---

## 1. Dataset Inventory Overview

| File | Size | Rows | Columns | Exact Row Duplicates | Primary Key (Verified) |
| --- | ---: | ---: | ---: | ---: | --- |
| `olist_orders_dataset.csv` | 16.84 MB | 99,441 | 8 | 0 (0.00%) | `order_id` |
| `olist_customers_dataset.csv` | 8.62 MB | 99,441 | 5 | 0 (0.00%) | `customer_id` |
| `olist_order_items_dataset.csv` | 14.72 MB | 112,650 | 7 | 0 (0.00%) | `(order_id, order_item_id)` |
| `olist_order_payments_dataset.csv` | 5.51 MB | 103,886 | 5 | 0 (0.00%) | `(order_id, payment_sequential)` |
| `olist_order_reviews_dataset.csv` | 13.78 MB | 99,224 | 7 | 0 (0.00%) | `(review_id, order_id)` (composite) |
| `olist_products_dataset.csv` | 2.27 MB | 32,951 | 9 | 0 (0.00%) | `product_id` |
| `olist_sellers_dataset.csv` | 0.17 MB | 3,095 | 4 | 0 (0.00%) | `seller_id` |
| `olist_geolocation_dataset.csv` | 58.44 MB | 1,000,163 | 5 | 261,831 (26.18%) | None (19,015 unique zip prefixes) |
| `product_category_name_translation.csv` | 2.61 KB | 71 | 2 | 0 (0.00%) | `product_category_name` |

---

## 2. Schema, Data Types, and Missing Values

*(Pandas `dtype` reported on default `pd.read_csv()` load; `blanks` denotes non-null strings that are empty after `.strip()`.)*

### `olist_orders_dataset.csv` (99,441 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `order_id` | `object` | 0 | 0.00% | 0 | 99,441 |
| `customer_id` | `object` | 0 | 0.00% | 0 | 99,441 |
| `order_status` | `object` | 0 | 0.00% | 0 | 8 |
| `order_purchase_timestamp` | `object` | 0 | 0.00% | 0 | 98,875 |
| `order_approved_at` | `object` | 160 | 0.16% | 0 | 90,733 |
| `order_delivered_carrier_date` | `object` | 1,783 | 1.79% | 0 | 81,018 |
| `order_delivered_customer_date` | `object` | 2,965 | 2.98% | 0 | 95,664 |
| `order_estimated_delivery_date` | `object` | 0 | 0.00% | 0 | 459 |

### `olist_customers_dataset.csv` (99,441 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `customer_id` | `object` | 0 | 0.00% | 0 | 99,441 |
| `customer_unique_id` | `object` | 0 | 0.00% | 0 | 96,096 |
| `customer_zip_code_prefix` | `int64` | 0 | 0.00% | 0 | 14,994 |
| `customer_city` | `object` | 0 | 0.00% | 0 | 4,119 |
| `customer_state` | `object` | 0 | 0.00% | 0 | 27 |

### `olist_order_items_dataset.csv` (112,650 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `order_id` | `object` | 0 | 0.00% | 0 | 98,666 |
| `order_item_id` | `int64` | 0 | 0.00% | 0 | 21 |
| `product_id` | `object` | 0 | 0.00% | 0 | 32,951 |
| `seller_id` | `object` | 0 | 0.00% | 0 | 3,095 |
| `shipping_limit_date` | `object` | 0 | 0.00% | 0 | 93,318 |
| `price` | `float64` | 0 | 0.00% | 0 | 5,968 |
| `freight_value` | `float64` | 0 | 0.00% | 0 | 6,999 |

### `olist_order_payments_dataset.csv` (103,886 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `order_id` | `object` | 0 | 0.00% | 0 | 99,440 |
| `payment_sequential` | `int64` | 0 | 0.00% | 0 | 29 |
| `payment_type` | `object` | 0 | 0.00% | 0 | 5 |
| `payment_installments` | `int64` | 0 | 0.00% | 0 | 24 |
| `payment_value` | `float64` | 0 | 0.00% | 0 | 29,077 |

### `olist_order_reviews_dataset.csv` (99,224 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `review_id` | `object` | 0 | 0.00% | 0 | 98,410 |
| `order_id` | `object` | 0 | 0.00% | 0 | 98,673 |
| `review_score` | `int64` | 0 | 0.00% | 0 | 5 |
| `review_comment_title` | `object` | 87,656 | 88.34% | 2 | 4,527 |
| `review_comment_message` | `object` | 58,247 | 58.70% | 27 | 36,159 |
| `review_creation_date` | `object` | 0 | 0.00% | 0 | 636 |
| `review_answer_timestamp` | `object` | 0 | 0.00% | 0 | 98,248 |

### `olist_products_dataset.csv` (32,951 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `product_id` | `object` | 0 | 0.00% | 0 | 32,951 |
| `product_category_name` | `object` | 610 | 1.85% | 0 | 73 |
| `product_name_lenght` | `float64` | 610 | 1.85% | 0 | 66 |
| `product_description_lenght` | `float64` | 610 | 1.85% | 0 | 2,960 |
| `product_photos_qty` | `float64` | 610 | 1.85% | 0 | 19 |
| `product_weight_g` | `float64` | 2 | 0.01% | 0 | 2,204 |
| `product_length_cm` | `float64` | 2 | 0.01% | 0 | 99 |
| `product_height_cm` | `float64` | 2 | 0.01% | 0 | 102 |
| `product_width_cm` | `float64` | 2 | 0.01% | 0 | 95 |

### `olist_sellers_dataset.csv` (3,095 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `seller_id` | `object` | 0 | 0.00% | 0 | 3,095 |
| `seller_zip_code_prefix` | `int64` | 0 | 0.00% | 0 | 2,246 |
| `seller_city` | `object` | 0 | 0.00% | 0 | 611 |
| `seller_state` | `object` | 0 | 0.00% | 0 | 23 |

### `olist_geolocation_dataset.csv` (1,000,163 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `geolocation_zip_code_prefix` | `int64` | 0 | 0.00% | 0 | 19,015 |
| `geolocation_lat` | `float64` | 0 | 0.00% | 0 | 717,360 |
| `geolocation_lng` | `float64` | 0 | 0.00% | 0 | 717,613 |
| `geolocation_city` | `object` | 0 | 0.00% | 0 | 8,011 |
| `geolocation_state` | `object` | 0 | 0.00% | 0 | 27 |

### `product_category_name_translation.csv` (71 rows)
| Column | Pandas Dtype | Nulls | Null % | Blanks | Distinct |
| --- | --- | ---: | ---: | ---: | ---: |
| `product_category_name` | `object` | 0 | 0.00% | 0 | 71 |
| `product_category_name_english` | `object` | 0 | 0.00% | 0 | 71 |

---

## 3. Dataset Relationship Overview

```mermaid
erDiagram
    CUSTOMERS ||--|| ORDERS : "customer_id (1:1)"
    ORDERS ||--o{ ORDER_ITEMS : "order_id (1:N)"
    ORDERS ||--o{ ORDER_PAYMENTS : "order_id (1:N)"
    ORDERS ||--o{ ORDER_REVIEWS : "order_id (1:N)"
    PRODUCTS ||--o{ ORDER_ITEMS : "product_id (1:N)"
    SELLERS ||--o{ ORDER_ITEMS : "seller_id (1:N)"
    CATEGORY_TRANSLATION |o--o{ PRODUCTS : "product_category_name (0..1:N)"
    GEOLOCATION }o..o{ CUSTOMERS : "zip_code_prefix (soft link)"
    GEOLOCATION }o..o{ SELLERS : "zip_code_prefix (soft link)"

    CUSTOMERS {
        string customer_id PK
        string customer_unique_id
        int customer_zip_code_prefix
        string customer_city
        string customer_state
    }
    ORDERS {
        string order_id PK
        string customer_id FK
        string order_status
        timestamp order_purchase_timestamp
    }
    ORDER_ITEMS {
        string order_id PK,FK
        int order_item_id PK
        string product_id FK
        string seller_id FK
        float price
        float freight_value
    }
    ORDER_PAYMENTS {
        string order_id PK,FK
        int payment_sequential PK
        string payment_type
        int payment_installments
        float payment_value
    }
    ORDER_REVIEWS {
        string review_id PK
        string order_id PK,FK
        int review_score
    }
    PRODUCTS {
        string product_id PK
        string product_category_name FK
    }
    SELLERS {
        string seller_id PK
        int seller_zip_code_prefix
        string seller_city
        string seller_state
    }
    CATEGORY_TRANSLATION {
        string product_category_name PK
        string product_category_name_english
    }
    GEOLOCATION {
        int geolocation_zip_code_prefix
        float geolocation_lat
        float geolocation_lng
        string geolocation_city
        string geolocation_state
    }
```

### Foreign-Key & Referential Integrity Findings

| Relationship (Child → Parent) | Child Non-Null Rows | Orphan Child Rows | Unreferenced Parent Rows | Cardinality & Notes |
| --- | ---: | ---: | ---: | --- |
| `orders.customer_id` → `customers.customer_id` | 99,441 | 0 | 0 | Strict 1:1 (`customer_id` is per-order; `customer_unique_id` identifies the person across orders). |
| `order_items.order_id` → `orders.order_id` | 112,650 | 0 | 775 orders | 1:N (`9,803` orders have >1 item, max `21` items). `775` orders have no line items. |
| `order_items.product_id` → `products.product_id` | 112,650 | 0 | 0 | N:1; every product in `products` appears in at least one order item. |
| `order_items.seller_id` → `sellers.seller_id` | 112,650 | 0 | 0 | N:1; every seller in `sellers` appears in at least one order item. |
| `order_payments.order_id` → `orders.order_id` | 103,886 | 0 | 1 order | 1:N (`2,961` orders have >1 payment, max `29`). Order `bfbd0f9bdef84302105ad712db648a6c` (`delivered`) has no payment row. |
| `order_reviews.order_id` → `orders.order_id` | 99,224 | 0 | 768 orders | M:N effectively (`547` orders have >1 review; `789` `review_id`s map to >1 `order_id`). `768` orders have no review. |
| `products.product_category_name` → `translation.product_category_name` | 32,341 | 13 rows (2 categories) | 0 | `610` products have `NULL` category; `13` products use `pc_gamer` or `portateis_cozinha_e_preparadores_de_alimentos` (absent from translation table). |
| `customers.customer_zip_code_prefix` → `geolocation.geolocation_zip_code_prefix` | 99,441 | 278 rows (157 prefixes) | 31,864 rows (4,178 prefixes) | Soft M:N join; `geolocation` must be aggregated/deduplicated by zip prefix before joining. |
| `sellers.seller_zip_code_prefix` → `geolocation.geolocation_zip_code_prefix` | 3,095 | 7 rows (7 prefixes) | 731,347 rows (16,776 prefixes) | Soft M:N join; `7` seller zip prefixes are absent from `geolocation`. |

---

## 4. Duplicate & Cardinality Analysis

1. **`olist_geolocation_dataset.csv` heavy duplication:** Contains **261,831 exact full-row duplicates** (26.18% of 1,000,163 rows), leaving 738,332 unique rows. Even after exact deduplication, the 19,015 distinct `geolocation_zip_code_prefix` values average ~38.8 distinct coordinate/city/state rows each because the table stores multiple lat/lng samples per 5-digit zip prefix.
2. **`olist_order_reviews_dataset.csv` non-unique `review_id` and `order_id`:**
   - **0 exact full-row duplicates**, but `review_id` is **not unique**: `98,410` unique `review_id`s across `99,224` rows (`814` extra rows across `789` distinct `review_id`s, totaling `1,603` rows in duplicate `review_id` groups). All `789` duplicated `review_id`s span multiple `order_id`s (with identical `review_score` within each `review_id`), likely reflecting multi-seller/split orders sharing one survey.
   - Similarly, `order_id` is not unique in reviews: `547` orders have more than one review (`1,098` rows). Only `(review_id, order_id)` is unique across all `99,224` rows.
3. **Repeat customers (`customer_id` vs `customer_unique_id`):** `customer_id` is unique per order (`99,441`), whereas `customer_unique_id` has `96,096` distinct values. Exactly `2,997` customers placed more than 1 order (up to `17` orders for a single `customer_unique_id`).

---

## 5. Timestamp Format & Range Analysis

All 8 timestamp columns across the dataset strictly conform to the string format `YYYY-MM-DD HH:MM:SS` (`0` non-matching strings and `0` unparseable values when parsed with `pd.to_datetime`), with no explicit timezone offset in the strings.

| Table & Column | Non-Null Count | Min Timestamp | Max Timestamp | Midnight (`00:00:00`) Rows | Notes |
| --- | ---: | --- | --- | ---: | --- |
| `orders.order_purchase_timestamp` | 99,441 | `2016-09-04 21:15:19` | `2018-10-17 17:30:18` | 1 (0.00%) | Complete, no nulls. |
| `orders.order_approved_at` | 99,281 | `2016-09-15 12:16:38` | `2018-09-03 17:40:06` | 0 (0.00%) | 160 nulls (14 in `delivered`, 141 `canceled`, 5 `created`). |
| `orders.order_delivered_carrier_date` | 97,658 | `2016-10-08 10:34:01` | `2018-09-11 19:48:28` | 1 (0.00%) | 1,783 nulls. |
| `orders.order_delivered_customer_date` | 96,476 | `2016-10-11 13:46:32` | `2018-10-17 13:22:46` | 0 (0.00%) | 2,965 nulls (8 in `delivered`). |
| `orders.order_estimated_delivery_date` | 99,441 | `2016-09-30 00:00:00` | `2018-11-12 00:00:00` | 99,441 (100.00%) | Date-only semantics stored at `00:00:00`. |
| `order_items.shipping_limit_date` | 112,650 | `2016-09-19 00:15:34` | `2020-04-09 22:35:08` | 0 (0.00%) | 4 rows extend into 2020 despite 2017 purchase dates. |
| `order_reviews.review_creation_date` | 99,224 | `2016-10-02 00:00:00` | `2018-08-31 00:00:00` | 99,139 (99.91%) | 85 rows have `01:00:00` on `2017-10-15` (84) and `2016-10-16` (1) — Brazil DST spring-forward dates. |
| `order_reviews.review_answer_timestamp` | 99,224 | `2016-10-07 18:32:28` | `2018-10-29 12:27:35` | 1 (0.00%) | Complete, no nulls. |

### Timestamp Anomalies
- **Out-of-order lifecycle timestamps (`orders`):**
  - `order_delivered_carrier_date < order_approved_at`: **1,359** orders
  - `order_delivered_carrier_date < order_purchase_timestamp`: **166** orders
  - `order_delivered_customer_date < order_approved_at`: **61** orders
  - `order_delivered_customer_date < order_delivered_carrier_date`: **23** orders
  - `order_delivered_customer_date > order_estimated_delivery_date` (late deliveries): **7,827** orders
- **Future/outlier `shipping_limit_date`:** 4 items (across 3 orders purchased in March–May 2017, including `c2bb89b5c1dd978d507284be78a04cb2`, `13bdf405f961a6deec817d817f5c6624`, and `9c94a4ea2f7876660fa6f1b59b69c8e6`) have `shipping_limit_date` in **2020** (`2020-02-03` to `2020-04-09`).
- **Pre-purchase / pre-delivery reviews:** `74` reviews have `review_creation_date < order_purchase_timestamp` (partly driven by `review_creation_date` being truncated to `00:00:00` on the purchase day), and `8,320` reviews were created before `order_delivered_customer_date`.

---

## 6. Data Quality Issues & Ingestion Considerations

1. **Zip Code Prefix Integer Truncation:**
   - Brazilian CEP prefixes are 5-digit strings (`01000`–`99999`), but all three location tables store them as `int64`, stripping leading zeros (`min=1001`).
   - Affected rows (`< 10000`): **23,995** in `customers` (24.13%), **1,027** in `sellers` (33.18%), and **245,733** in `geolocation` (24.57%). Must be zero-padded to 5 characters (`zfill(5)`) as strings during ingestion.
2. **Geolocation Coordinates & Text Inconsistencies:**
   - **31 rows** in `geolocation` fall outside Brazil's rough bounding box (`-34 <= lat <= 6`, `-75 <= lng <= -32`), reaching `lat` up to `45.07` and `lng` from `-101.47` to `121.11` (likely sign-flip or GPS/geocoding errors).
   - **8 zip code prefixes** in `geolocation` map to **more than one state** (e.g., `2116` mapped to both `SP` and `RN`; `4011` mapped to `SP` and `AC`).
   - **8,556 zip code prefixes** map to multiple city spellings (mixed accented vs unaccented forms like `sao paulo` vs `são paulo`, plus URL-encoded entities like `são joão do pau d%26apos%3balho` and symbols like `* cidade`).
   - `geolocation_city` has **73,442** non-ASCII rows and `seller_city` has **3** non-ASCII rows, whereas `customer_city` has **0** non-ASCII rows (normalized). `seller_city` also contains dirty entries such as `"04482255"`, `"auriflama/sp"`, `"rio de janeiro \\rio de janeiro"`, and `"novo hamburgo, rio grande do sul, brasil"`.
3. **Order Status vs. Lifecycle Completeness:**
   - `order_status` breakdown: `delivered` (96,478), `shipped` (1,107), `canceled` (625), `unavailable` (609), `invoiced` (314), `processing` (301), `created` (5), `approved` (2).
   - **14** `delivered` orders are missing `order_approved_at`, **2** are missing `order_delivered_carrier_date`, and **8** are missing `order_delivered_customer_date`.
   - **6** `canceled` orders have a populated `order_delivered_customer_date` and **75** have `order_delivered_carrier_date`.
   - **775** orders have no rows in `order_items` (mostly `unavailable`: 603, `canceled`: 164, `created`: 5, `invoiced`: 2, `shipped`: 1).
   - **1** `delivered` order (`bfbd0f9bdef84302105ad712db648a6c`) has no rows in `order_payments`.
4. **Payment & Financial Discrepancies:**
   - `payment_type` includes **3 rows** with `'not_defined'` (all `payment_value = 0.0`, all linked to `canceled` orders).
   - **9 rows** have `payment_value == 0.0` (6 `voucher`, 3 `not_defined`).
   - **2 rows** (`credit_card`) have `payment_installments == 0`.
   - Comparing `SUM(price + freight_value)` vs `SUM(payment_value)` across the `98,665` orders present in both tables: `98,362` match within `0.01`, **303** orders differ by `> 0.01`, and **249** orders differ by `> 1.00` (largest discrepancy: `182.81` on order `ce6d150fb29ada17d2082f4847107665`).
   - `order_items.freight_value` is `0.00` on **383** rows (`price` is always `>= 0.85`).
5. **Product Schema Typos, Nulls & Unmapped Categories:**
   - Source column names contain typos: `product_name_lenght` and `product_description_lenght` (`lenght` instead of `length`).
   - **610 products** (1.85%) simultaneously lack `product_category_name`, `product_name_lenght`, `product_description_lenght`, and `product_photos_qty` (forcing numeric columns to `float64` due to NaNs).
   - **2 products** (`09ff539a621711667c43eba6a3bd8466`, `5eb564652db742ff8f28759cd8d2652a`) are missing `product_weight_g` and all three dimensions (`length`, `height`, `width`), and **4 products** have `product_weight_g == 0.0`.
   - **2 Portuguese categories** (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`, covering **13 products**) exist in `olist_products_dataset.csv` but are missing from `product_category_name_translation.csv`.
6. **Multiline & Blank Review Text:**
   - `review_comment_title` is `88.34%` null (`2` whitespace-only strings); `review_comment_message` is `58.70%` null (`27` whitespace-only strings) and contains embedded newlines (`\r` / `\n`) in **3,852** rows, requiring proper CSV multiline/quoting handling in downstream ingestion.
