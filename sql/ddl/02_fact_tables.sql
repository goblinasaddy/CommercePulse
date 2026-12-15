-- ============================================================================
-- CommercePulse - Olist Transactional / Fact Tables
-- Target DBMS: PostgreSQL 17
-- Execution Order: Run after 01_dimension_tables.sql
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Orders (from olist_orders_dataset.csv)
--    Note: `customer_id` has a UNIQUE constraint reflecting the verified 1:1
--    mapping with `olist.customers`. Lifecycle timestamp ordering CHECKs
--    (e.g., carrier >= approved) are intentionally omitted because 1,359
--    historical records exhibit out-of-order carrier/approval timestamps.
--    `order_estimated_delivery_date` uses DATE because 100% of raw values
--    carry midnight `00:00:00` time components.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.orders (
    order_id                        CHAR(32)    NOT NULL,
    customer_id                     CHAR(32)    NOT NULL,
    order_status                    VARCHAR(16) NOT NULL,
    order_purchase_timestamp        TIMESTAMPTZ NOT NULL,
    order_approved_at               TIMESTAMPTZ NULL,
    order_delivered_carrier_date    TIMESTAMPTZ NULL,
    order_delivered_customer_date   TIMESTAMPTZ NULL,
    order_estimated_delivery_date   DATE        NOT NULL,
    CONSTRAINT pk_orders PRIMARY KEY (order_id),
    CONSTRAINT uq_orders_customer_id UNIQUE (customer_id),
    CONSTRAINT fk_orders_customer
        FOREIGN KEY (customer_id)
        REFERENCES olist.customers (customer_id)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT ck_orders_id_format CHECK (order_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT ck_orders_status CHECK (
        order_status IN (
            'created',
            'approved',
            'invoiced',
            'processing',
            'shipped',
            'delivered',
            'unavailable',
            'canceled'
        )
    )
);

COMMENT ON TABLE olist.orders IS
    'Core order header table tracking order status and fulfillment lifecycle timestamps.';

-- ----------------------------------------------------------------------------
-- 2. Order Items (from olist_order_items_dataset.csv)
--    Note: Grain is one line item (`order_item_id` 1..21) per order.
--    775 orders (primarily unavailable/canceled) have zero line items.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.order_items (
    order_id            CHAR(32)       NOT NULL,
    order_item_id       SMALLINT       NOT NULL,
    product_id          CHAR(32)       NOT NULL,
    seller_id           CHAR(32)       NOT NULL,
    shipping_limit_date TIMESTAMPTZ    NOT NULL,
    price               NUMERIC(10, 2) NOT NULL,
    freight_value       NUMERIC(10, 2) NOT NULL,
    CONSTRAINT pk_order_items PRIMARY KEY (order_id, order_item_id),
    CONSTRAINT fk_order_items_order
        FOREIGN KEY (order_id)
        REFERENCES olist.orders (order_id)
        ON UPDATE RESTRICT
        ON DELETE CASCADE,
    CONSTRAINT fk_order_items_product
        FOREIGN KEY (product_id)
        REFERENCES olist.products (product_id)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT fk_order_items_seller
        FOREIGN KEY (seller_id)
        REFERENCES olist.sellers (seller_id)
        ON UPDATE RESTRICT
        ON DELETE RESTRICT,
    CONSTRAINT ck_order_items_seq CHECK (order_item_id >= 1),
    CONSTRAINT ck_order_items_price CHECK (price >= 0),
    CONSTRAINT ck_order_items_freight CHECK (freight_value >= 0)
);

COMMENT ON TABLE olist.order_items IS
    'Order line items linking orders, products, and sellers with item price and freight.';

-- ----------------------------------------------------------------------------
-- 3. Order Payments (from olist_order_payments_dataset.csv)
--    Note: An order may have multiple sequential payments (max 29).
--    `payment_installments >= 0` accommodates 2 observed credit_card rows with 0;
--    `payment_value >= 0` accommodates 9 observed rows with 0.00;
--    `payment_type` includes 'not_defined' (3 canceled-order rows).
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.order_payments (
    order_id                CHAR(32)       NOT NULL,
    payment_sequential      SMALLINT       NOT NULL,
    payment_type            VARCHAR(16)    NOT NULL,
    payment_installments    SMALLINT       NOT NULL,
    payment_value           NUMERIC(10, 2) NOT NULL,
    CONSTRAINT pk_order_payments PRIMARY KEY (order_id, payment_sequential),
    CONSTRAINT fk_order_payments_order
        FOREIGN KEY (order_id)
        REFERENCES olist.orders (order_id)
        ON UPDATE RESTRICT
        ON DELETE CASCADE,
    CONSTRAINT ck_order_payments_seq CHECK (payment_sequential >= 1),
    CONSTRAINT ck_order_payments_type CHECK (
        payment_type IN (
            'credit_card',
            'boleto',
            'voucher',
            'debit_card',
            'not_defined'
        )
    ),
    CONSTRAINT ck_order_payments_installments CHECK (payment_installments >= 0),
    CONSTRAINT ck_order_payments_value CHECK (payment_value >= 0)
);

COMMENT ON TABLE olist.order_payments IS
    'Payment transactions per order, supporting split/multi-tender payments.';

-- ----------------------------------------------------------------------------
-- 4. Order Reviews (from olist_order_reviews_dataset.csv)
--    Note: Composite PK `(review_id, order_id)` is required because 789
--    review_ids span multiple order_ids and 547 orders have multiple reviews.
--    `review_creation_date` is TIMESTAMPTZ because 85 rows on Brazil DST
--    transition dates carry 01:00:00 instead of 00:00:00.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.order_reviews (
    review_id               CHAR(32)     NOT NULL,
    order_id                CHAR(32)     NOT NULL,
    review_score            SMALLINT     NOT NULL,
    review_comment_title    VARCHAR(100) NULL,
    review_comment_message  TEXT         NULL,
    review_creation_date    TIMESTAMPTZ  NOT NULL,
    review_answer_timestamp TIMESTAMPTZ  NOT NULL,
    CONSTRAINT pk_order_reviews PRIMARY KEY (review_id, order_id),
    CONSTRAINT fk_order_reviews_order
        FOREIGN KEY (order_id)
        REFERENCES olist.orders (order_id)
        ON UPDATE RESTRICT
        ON DELETE CASCADE,
    CONSTRAINT ck_order_reviews_id_format CHECK (review_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT ck_order_reviews_score CHECK (review_score BETWEEN 1 AND 5),
    CONSTRAINT ck_order_reviews_answer_after_creation
        CHECK (review_answer_timestamp >= review_creation_date)
);

COMMENT ON TABLE olist.order_reviews IS
    'Customer satisfaction surveys and comments linked to orders (M:N normalized via composite PK).';
