-- ============================================================================
-- CommercePulse - Olist Secondary, Foreign Key & Analytical Indexes
-- Target DBMS: PostgreSQL 17
-- Execution Order: Run after 02_fact_tables.sql (or after bulk initial load)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Customers & Sellers (Cohort, LTV, and Geographic Filtering)
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_customers_unique_id
    ON olist.customers (customer_unique_id);

CREATE INDEX IF NOT EXISTS idx_customers_state_zip
    ON olist.customers (state, zip_code_prefix);

CREATE INDEX IF NOT EXISTS idx_sellers_state_zip
    ON olist.sellers (state, zip_code_prefix);

CREATE INDEX IF NOT EXISTS idx_geolocation_state_city
    ON olist.geolocation (state, city);

-- ----------------------------------------------------------------------------
-- Products (FK Join & Category Rollups)
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_products_category_name
    ON olist.products (category_name);

-- ----------------------------------------------------------------------------
-- Orders (Time-Series Windowing, Status Filtering, Delivery SLA Analytics)
-- Note: `customer_id` is already indexed by `uq_orders_customer_id`.
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_orders_purchase_timestamp
    ON olist.orders (order_purchase_timestamp);

CREATE INDEX IF NOT EXISTS idx_orders_status_purchase_ts
    ON olist.orders (order_status, order_purchase_timestamp);

CREATE INDEX IF NOT EXISTS idx_orders_delivered_customer_date
    ON olist.orders (order_delivered_customer_date)
    WHERE order_delivered_customer_date IS NOT NULL;

-- ----------------------------------------------------------------------------
-- Order Items (FK Indexes & Product/Seller/SLA Aggregations)
-- Note: `order_id` is the leading column of `pk_order_items`.
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_order_items_product_id
    ON olist.order_items (product_id);

CREATE INDEX IF NOT EXISTS idx_order_items_seller_id
    ON olist.order_items (seller_id);

CREATE INDEX IF NOT EXISTS idx_order_items_shipping_limit_date
    ON olist.order_items (shipping_limit_date);

-- ----------------------------------------------------------------------------
-- Order Payments (Payment Method Analysis)
-- Note: `order_id` is the leading column of `pk_order_payments`.
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_order_payments_type
    ON olist.order_payments (payment_type);

-- ----------------------------------------------------------------------------
-- Order Reviews (FK Index on trailing PK column & CSAT Time-Series)
-- Note: `pk_order_reviews` is (review_id, order_id), so `order_id` needs a
-- dedicated index for efficient order->review joins and cascade checks.
-- ----------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_order_reviews_order_id
    ON olist.order_reviews (order_id);

CREATE INDEX IF NOT EXISTS idx_order_reviews_score
    ON olist.order_reviews (review_score);

CREATE INDEX IF NOT EXISTS idx_order_reviews_creation_date
    ON olist.order_reviews (review_creation_date);
