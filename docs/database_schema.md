# CommercePulse — PostgreSQL Relational Schema Design (Olist)

> **Target DBMS:** PostgreSQL 17 (`commercepulse` database, `olist` schema)  
> **Basis:** Empirical findings in [dataset_exploration.md](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/docs/dataset_exploration.md)  
> **DDL Scripts:** [00_create_schema.sql](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/sql/ddl/00_create_schema.sql), [01_dimension_tables.sql](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/sql/ddl/01_dimension_tables.sql), [02_fact_tables.sql](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/sql/ddl/02_fact_tables.sql), [03_indexes.sql](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/sql/ddl/03_indexes.sql)

---

## 1. Architecture & Execution Order

All Olist entities reside in a dedicated `olist` schema within the `commercepulse` PostgreSQL 17 database. Isolating normalized source tables in `olist` avoids colliding with future downstream `staging` or `analytics` (star-schema/mart) schemas built by subsequent data engineering pipelines.

Execute the DDL scripts in the following dependency order:
1. `sql/ddl/00_create_schema.sql` — Creates the `olist` schema.
2. `sql/ddl/01_dimension_tables.sql` — Creates lookup and entity tables (`product_categories`, `geolocation`, `customers`, `sellers`, `products`).
3. `sql/ddl/02_fact_tables.sql` — Creates transactional tables (`orders`, `order_items`, `order_payments`, `order_reviews`).
4. `sql/ddl/03_indexes.sql` — Creates secondary, foreign-key, partial, and analytical indexes.

---

## 2. Entity-Relationship (ER) Diagram

```mermaid
erDiagram
    PRODUCT_CATEGORIES |o--o{ PRODUCTS : "category_name (0..1:N)"
    CUSTOMERS ||--|| ORDERS : "customer_id (1:1)"
    ORDERS ||--o{ ORDER_ITEMS : "order_id (1:N)"
    PRODUCTS ||--o{ ORDER_ITEMS : "product_id (1:N)"
    SELLERS ||--o{ ORDER_ITEMS : "seller_id (1:N)"
    ORDERS ||--o{ ORDER_PAYMENTS : "order_id (1:N)"
    ORDERS ||--o{ ORDER_REVIEWS : "order_id (1:N)"
    GEOLOCATION |o..o{ CUSTOMERS : "zip_code_prefix (soft link)"
    GEOLOCATION |o..o{ SELLERS : "zip_code_prefix (soft link)"

    PRODUCT_CATEGORIES {
        varchar(64) category_name PK
        varchar(64) category_name_en "NULL"
    }
    GEOLOCATION {
        char(5) zip_code_prefix PK
        double_precision latitude
        double_precision longitude
        varchar(64) city
        char(2) state
        integer coordinate_sample_count
    }
    CUSTOMERS {
        char(32) customer_id PK
        char(32) customer_unique_id
        char(5) zip_code_prefix
        varchar(64) city
        char(2) state
    }
    SELLERS {
        char(32) seller_id PK
        char(5) zip_code_prefix
        varchar(64) city
        char(2) state
    }
    PRODUCTS {
        char(32) product_id PK
        varchar(64) category_name FK "NULL"
        smallint product_name_length "NULL"
        integer product_description_length "NULL"
        smallint product_photos_qty "NULL"
        integer product_weight_g "NULL"
        smallint product_length_cm "NULL"
        smallint product_height_cm "NULL"
        smallint product_width_cm "NULL"
    }
    ORDERS {
        char(32) order_id PK
        char(32) customer_id FK,UK
        varchar(16) order_status
        timestamptz order_purchase_timestamp
        timestamptz order_approved_at "NULL"
        timestamptz order_delivered_carrier_date "NULL"
        timestamptz order_delivered_customer_date "NULL"
        date order_estimated_delivery_date
    }
    ORDER_ITEMS {
        char(32) order_id PK,FK
        smallint order_item_id PK
        char(32) product_id FK
        char(32) seller_id FK
        timestamptz shipping_limit_date
        numeric(10,2) price
        numeric(10,2) freight_value
    }
    ORDER_PAYMENTS {
        char(32) order_id PK,FK
        smallint payment_sequential PK
        varchar(16) payment_type
        smallint payment_installments
        numeric(10,2) payment_value
    }
    ORDER_REVIEWS {
        char(32) review_id PK
        char(32) order_id PK,FK
        smallint review_score
        varchar(100) review_comment_title "NULL"
        text review_comment_message "NULL"
        timestamptz review_creation_date
        timestamptz review_answer_timestamp
    }
```

---

## 3. Table Specifications

### 3.1 `olist.product_categories`
Source: `product_category_name_translation.csv` (71 rows) supplemented by untranslated categories discovered in `olist_products_dataset.csv` (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `category_name` | `VARCHAR(64)` | `NOT NULL` | `PRIMARY KEY`, `CHECK (btrim(category_name) <> '')` | Maps `product_category_name` (max observed 46 chars). |
| `category_name_en` | `VARCHAR(64)` | `NULL` | — | Maps `product_category_name_english` (max observed 39 chars; nullable for untranslated categories). |

### 3.2 `olist.geolocation`
Source: `olist_geolocation_dataset.csv` (1,000,163 raw rows deduplicated/aggregated to 19,015 unique zip prefixes).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `zip_code_prefix` | `CHAR(5)` | `NOT NULL` | `PRIMARY KEY`, `CHECK (zip_code_prefix ~ '^[0-9]{5}$')` | Zero-padded 5-char CEP from `geolocation_zip_code_prefix`. |
| `latitude` | `DOUBLE PRECISION` | `NOT NULL` | `CHECK (latitude BETWEEN -90.0 AND 90.0)` | Centroid of `geolocation_lat`. |
| `longitude` | `DOUBLE PRECISION` | `NOT NULL` | `CHECK (longitude BETWEEN -180.0 AND 180.0)` | Centroid of `geolocation_lng`. |
| `city` | `VARCHAR(64)` | `NOT NULL` | — | Canonical normalized city from `geolocation_city` (max observed 38 chars). |
| `state` | `CHAR(2)` | `NOT NULL` | `CHECK (state ~ '^[A-Z]{2}$')` | Canonical UF code from `geolocation_state`. |
| `coordinate_sample_count` | `INTEGER` | `NOT NULL` | `DEFAULT 1`, `CHECK (coordinate_sample_count >= 1)` | Number of raw coordinate rows aggregated per prefix. |

### 3.3 `olist.customers`
Source: `olist_customers_dataset.csv` (99,441 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `customer_id` | `CHAR(32)` | `NOT NULL` | `PRIMARY KEY`, `CHECK (~ '^[0-9a-f]{32}$')` | Order-scoped customer key. |
| `customer_unique_id` | `CHAR(32)` | `NOT NULL` | `CHECK (~ '^[0-9a-f]{32}$')` | Person-level identifier (96,096 distinct buyers). |
| `zip_code_prefix` | `CHAR(5)` | `NOT NULL` | `CHECK (~ '^[0-9]{5}$')` | Zero-padded from `customer_zip_code_prefix`; soft link to `geolocation`. |
| `city` | `VARCHAR(64)` | `NOT NULL` | — | Maps `customer_city` (max observed 32 chars). |
| `state` | `CHAR(2)` | `NOT NULL` | `CHECK (~ '^[A-Z]{2}$')` | Maps `customer_state` (27 Brazilian states). |

### 3.4 `olist.sellers`
Source: `olist_sellers_dataset.csv` (3,095 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `seller_id` | `CHAR(32)` | `NOT NULL` | `PRIMARY KEY`, `CHECK (~ '^[0-9a-f]{32}$')` | Unique seller identifier. |
| `zip_code_prefix` | `CHAR(5)` | `NOT NULL` | `CHECK (~ '^[0-9]{5}$')` | Zero-padded from `seller_zip_code_prefix`; soft link to `geolocation`. |
| `city` | `VARCHAR(64)` | `NOT NULL` | — | Maps `seller_city` (max observed 40 chars). |
| `state` | `CHAR(2)` | `NOT NULL` | `CHECK (~ '^[A-Z]{2}$')` | Maps `seller_state` (23 observed states). |

### 3.5 `olist.products`
Source: `olist_products_dataset.csv` (32,951 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `product_id` | `CHAR(32)` | `NOT NULL` | `PRIMARY KEY`, `CHECK (~ '^[0-9a-f]{32}$')` | Unique product identifier. |
| `category_name` | `VARCHAR(64)` | `NULL` | `FK -> olist.product_categories(category_name)` | Maps `product_category_name` (610 nulls). |
| `product_name_length` | `SMALLINT` | `NULL` | `CHECK (>= 0)` | Fixes source typo `product_name_lenght` (max 76; 610 nulls). |
| `product_description_length` | `INTEGER` | `NULL` | `CHECK (>= 0)` | Fixes source typo `product_description_lenght` (max 3,992; 610 nulls). |
| `product_photos_qty` | `SMALLINT` | `NULL` | `CHECK (>= 0)` | Maps `product_photos_qty` (max 20; 610 nulls). |
| `product_weight_g` | `INTEGER` | `NULL` | `CHECK (>= 0)` | Max 40,425 exceeds `SMALLINT`; 2 nulls, 4 zeros. |
| `product_length_cm` | `SMALLINT` | `NULL` | `CHECK (> 0)` | Min 7, max 105; 2 nulls. |
| `product_height_cm` | `SMALLINT` | `NULL` | `CHECK (> 0)` | Min 2, max 105; 2 nulls. |
| `product_width_cm` | `SMALLINT` | `NULL` | `CHECK (> 0)` | Min 6, max 118; 2 nulls. |

### 3.6 `olist.orders`
Source: `olist_orders_dataset.csv` (99,441 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `order_id` | `CHAR(32)` | `NOT NULL` | `PRIMARY KEY`, `CHECK (~ '^[0-9a-f]{32}$')` | Unique order identifier. |
| `customer_id` | `CHAR(32)` | `NOT NULL` | `UNIQUE`, `FK -> olist.customers(customer_id)` | Enforces 1:1 order-to-customer-snapshot cardinality. |
| `order_status` | `VARCHAR(16)` | `NOT NULL` | `CHECK (IN 8 observed statuses)` | `created`, `approved`, `invoiced`, `processing`, `shipped`, `delivered`, `unavailable`, `canceled`. |
| `order_purchase_timestamp` | `TIMESTAMPTZ` | `NOT NULL` | — | Order creation timestamp. |
| `order_approved_at` | `TIMESTAMPTZ` | `NULL` | — | 160 nulls (including 14 `delivered` orders). |
| `order_delivered_carrier_date` | `TIMESTAMPTZ` | `NULL` | — | 1,783 nulls. |
| `order_delivered_customer_date` | `TIMESTAMPTZ` | `NULL` | — | 2,965 nulls (including 8 `delivered` orders). |
| `order_estimated_delivery_date` | `DATE` | `NOT NULL` | — | 100% of raw values are midnight `00:00:00`. |

### 3.7 `olist.order_items`
Source: `olist_order_items_dataset.csv` (112,650 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `order_id` | `CHAR(32)` | `NOT NULL` | `PK (col 1)`, `FK -> olist.orders(order_id)` | Parent order reference. |
| `order_item_id` | `SMALLINT` | `NOT NULL` | `PK (col 2)`, `CHECK (>= 1)` | Sequential item number within order (1..21). |
| `product_id` | `CHAR(32)` | `NOT NULL` | `FK -> olist.products(product_id)` | Product reference. |
| `seller_id` | `CHAR(32)` | `NOT NULL` | `FK -> olist.sellers(seller_id)` | Fulfilling seller reference. |
| `shipping_limit_date` | `TIMESTAMPTZ` | `NOT NULL` | — | Seller dispatch deadline (includes 4 rows in 2020). |
| `price` | `NUMERIC(10, 2)` | `NOT NULL` | `CHECK (price >= 0)` | Item unit price in BRL (min 0.85, max 6,735.00). |
| `freight_value` | `NUMERIC(10, 2)` | `NOT NULL` | `CHECK (freight_value >= 0)` | Item freight in BRL (min 0.00, max 409.68). |

### 3.8 `olist.order_payments`
Source: `olist_order_payments_dataset.csv` (103,886 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `order_id` | `CHAR(32)` | `NOT NULL` | `PK (col 1)`, `FK -> olist.orders(order_id)` | Parent order reference. |
| `payment_sequential` | `SMALLINT` | `NOT NULL` | `PK (col 2)`, `CHECK (>= 1)` | Payment sequence per order (1..29). |
| `payment_type` | `VARCHAR(16)` | `NOT NULL` | `CHECK (IN 5 observed types)` | `credit_card`, `boleto`, `voucher`, `debit_card`, `not_defined`. |
| `payment_installments` | `SMALLINT` | `NOT NULL` | `CHECK (>= 0)` | Observed range 0..24 (2 credit_card rows have 0). |
| `payment_value` | `NUMERIC(10, 2)` | `NOT NULL` | `CHECK (>= 0)` | Payment amount in BRL (min 0.00, max 13,664.08). |

### 3.9 `olist.order_reviews`
Source: `olist_order_reviews_dataset.csv` (99,224 rows).

| Column | PostgreSQL Type | Nullable | Constraints | Notes / Source Mapping |
| --- | --- | --- | --- | --- |
| `review_id` | `CHAR(32)` | `NOT NULL` | `PK (col 1)`, `CHECK (~ '^[0-9a-f]{32}$')` | Survey identifier (789 IDs span multiple orders). |
| `order_id` | `CHAR(32)` | `NOT NULL` | `PK (col 2)`, `FK -> olist.orders(order_id)` | Order reference (547 orders have >1 review). |
| `review_score` | `SMALLINT` | `NOT NULL` | `CHECK (review_score BETWEEN 1 AND 5)` | Star rating (1–5). |
| `review_comment_title` | `VARCHAR(100)` | `NULL` | — | Optional title (88.34% null; max observed 26 chars). |
| `review_comment_message` | `TEXT` | `NULL` | — | Optional body (58.70% null; max 208 chars, contains `\r`/`\n`). |
| `review_creation_date` | `TIMESTAMPTZ` | `NOT NULL` | — | Survey sent timestamp (85 DST rows carry `01:00:00`). |
| `review_answer_timestamp` | `TIMESTAMPTZ` | `NOT NULL` | `CHECK (review_answer_timestamp >= review_creation_date)` | Customer response timestamp (0 violations). |

---

## 4. Referential Integrity Strategy

| Constraint | Child → Parent | `ON UPDATE` | `ON DELETE` | Rationale |
| --- | --- | --- | --- | --- |
| `fk_products_category` | `products.category_name` → `product_categories.category_name` | `CASCADE` | `RESTRICT` | Allows category label corrections to propagate while protecting referenced categories from accidental deletion. |
| `fk_orders_customer` | `orders.customer_id` → `customers.customer_id` | `RESTRICT` | `RESTRICT` | Prevents orphaned orders; immutable 32-char IDs should not be updated. |
| `fk_order_items_order` | `order_items.order_id` → `orders.order_id` | `RESTRICT` | `CASCADE` | Line items have no independent lifecycle outside their parent order. |
| `fk_order_items_product` | `order_items.product_id` → `products.product_id` | `RESTRICT` | `RESTRICT` | Preserves historical sales integrity for sold products. |
| `fk_order_items_seller` | `order_items.seller_id` → `sellers.seller_id` | `RESTRICT` | `RESTRICT` | Preserves historical sales integrity for active/past sellers. |
| `fk_order_payments_order` | `order_payments.order_id` → `orders.order_id` | `RESTRICT` | `CASCADE` | Payments are strictly dependent child records of an order. |
| `fk_order_reviews_order` | `order_reviews.order_id` → `orders.order_id` | `RESTRICT` | `CASCADE` | Deleting an order cleans up its associated review links. |
| *Soft link* | `customers.zip_code_prefix`, `sellers.zip_code_prefix` → `geolocation.zip_code_prefix` | — | — | **No hard FK:** 157 customer zip prefixes (278 rows) and 7 seller zip prefixes are absent from `olist_geolocation_dataset.csv`. Analytical queries should `LEFT JOIN olist.geolocation`. |

---

## 5. Indexing Strategy

PostgreSQL creates unique B-tree indexes for `PRIMARY KEY` and `UNIQUE` constraints automatically, but **does not automatically index foreign keys** or trailing columns in composite PKs. [03_indexes.sql](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/sql/ddl/03_indexes.sql) adds targeted indexes for joins and analytical pipelines:

| Index | Table & Columns | Purpose |
| --- | --- | --- |
| `idx_customers_unique_id` | `olist.customers (customer_unique_id)` | Customer retention, cohort, RFM, and repeat-purchase aggregations across `customer_id` snapshots. |
| `idx_customers_state_zip` | `olist.customers (state, zip_code_prefix)` | Regional demand slicing and geospatial `LEFT JOIN` lookups. |
| `idx_sellers_state_zip` | `olist.sellers (state, zip_code_prefix)` | Seller geographic distribution and origin-to-destination freight distance pipelines. |
| `idx_geolocation_state_city` | `olist.geolocation (state, city)` | City/state coordinate lookups. |
| `idx_products_category_name` | `olist.products (category_name)` | Foreign-key index and category-level GMV/margin rollups. |
| `idx_orders_purchase_timestamp` | `olist.orders (order_purchase_timestamp)` | Time-series reporting and incremental CDC/watermark extraction. |
| `idx_orders_status_purchase_ts` | `olist.orders (order_status, order_purchase_timestamp)` | Composite index for `WHERE order_status = 'delivered'` time-window queries. |
| `idx_orders_delivered_customer_date` | `olist.orders (order_delivered_customer_date) WHERE order_delivered_customer_date IS NOT NULL` | Partial index excluding undelivered orders for delivery SLA and lead-time metrics. |
| `idx_order_items_product_id` | `olist.order_items (product_id)` | Foreign-key index and product-level sales/return analytics. |
| `idx_order_items_seller_id` | `olist.order_items (seller_id)` | Foreign-key index and seller performance scorecards. |
| `idx_order_items_shipping_limit_date` | `olist.order_items (shipping_limit_date)` | Seller dispatch SLA compliance checks. |
| `idx_order_payments_type` | `olist.order_payments (payment_type)` | Payment method share and installment distribution reporting. |
| `idx_order_reviews_order_id` | `olist.order_reviews (order_id)` | **Critical FK index** on trailing composite PK column `(review_id, order_id)` for `orders ↔ reviews` joins and cascade checks. |
| `idx_order_reviews_score` | `olist.order_reviews (review_score)` | CSAT/NPS score segmentation. |
| `idx_order_reviews_creation_date` | `olist.order_reviews (review_creation_date)` | Review volume and sentiment trends over time. |

---

## 6. Key Schema Design Decisions

1. **Preserving `customer_id` as the `olist.customers` Primary Key (No Over-Normalization of Buyers):**
   - Exploration revealed that `2,997` repeat buyers (`customer_unique_id`) placed multiple orders, and **250 of them changed `zip_code_prefix` across orders** (`39` spanned multiple states).
   - Splitting out a single-row buyer dimension and dropping order-level addresses would lose historical shipping geography, while a full SCD Type-2 customer dimension belongs in the downstream analytical mart. Keeping `olist.customers` at the `customer_id` grain with a `UNIQUE` FK on `orders(customer_id)` and an index on `customer_unique_id` accurately reflects the 1:1 source grain without losing address history.

2. **Deduplicating `olist.geolocation` to 5-Digit `zip_code_prefix`:**
   - The raw file has **261,831 exact duplicates (26.18%)**, 8 zip prefixes spanning multiple states, 8,556 prefixes with inconsistent city spellings, and 31 coordinates outside Brazil's bounding box.
   - Storing 1M noisy points in an operational relational table breaks uniqueness. Aggregating to one canonical centroid row per zero-padded `CHAR(5)` `zip_code_prefix` (retaining `coordinate_sample_count`) provides a clean `19,015`-row lookup table. ETL pipelines should left-pad integer prefixes (`zfill(5)`), normalize city text (stripping accents/HTML entities), resolve multi-state conflicts by majority mode, and exclude out-of-Brazil coordinate outliers before computing centroids.

3. **Zero-Padded `CHAR(5)` Postal Code Prefixes & Fixed `CHAR(32)` Hash IDs:**
   - `24.13%` of customer rows, `33.18%` of seller rows, and `24.57%` of geolocation rows have integer prefixes `< 10000` due to CSV integer export stripping leading zeros. Modeling `zip_code_prefix` as `CHAR(5)` with `CHECK (zip_code_prefix ~ '^[0-9]{5}$')` prevents silent corruption.
   - All entity UUID/MD5-style IDs are strictly 32 lowercase hex characters (`min_len = max_len = 32`), making `CHAR(32)` exact and self-documenting.

4. **Handling Untranslated Categories via Nullable `category_name_en`:**
   - `13` products reference `pc_gamer` or `portateis_cozinha_e_preparadores_de_alimentos`, which are absent from `product_category_name_translation.csv`. Making `category_name_en` nullable in `olist.product_categories` allows ETL to seed those 2 categories so strict FK integrity holds for all non-null `products.category_name` values.

5. **Composite PK `(review_id, order_id)` for `olist.order_reviews`:**
   - `789` `review_id`s appear across multiple orders (always with identical score, title, message, and timestamps), and `547` orders have multiple reviews. Using `(review_id, order_id)` as the composite primary key avoids unnecessary denormalization or artificial surrogate keys while guaranteeing uniqueness across all `99,224` rows.

6. **Timestamp Semantics & Intentional Omission of Fragile Lifecycle Checks:**
   - All raw timestamps lack timezone offsets and reflect Brazil local time (`America/Sao_Paulo`), evidenced by `85` `review_creation_date` values showing `01:00:00` on DST spring-forward dates (`2016-10-16` and `2017-10-15`). Storing timestamps as `TIMESTAMPTZ` (parsed as `America/Sao_Paulo` at load time) ensures unambiguous UTC storage, while `order_estimated_delivery_date` (`100%` `00:00:00`) is typed as `DATE`.
   - Chronological `CHECK` constraints between `orders` timestamps are intentionally omitted because `1,359` orders have `order_delivered_carrier_date < order_approved_at` and `23` have `order_delivered_customer_date < order_delivered_carrier_date`. Conversely, `review_answer_timestamp >= review_creation_date` has `0` violations and is enforced.

7. **Exact Currency & Non-Negative Bounds (`NUMERIC(10, 2)`):**
   - Using `NUMERIC(10, 2)` avoids floating-point rounding drift in financial aggregations (`price`, `freight_value`, `payment_value`). `CHECK (>= 0)` constraints accommodate valid zero-freight items (`383` rows), zero-value vouchers/`not_defined` payments (`9` rows), and `0` installments (`2` rows), while guarding against negative amounts.
