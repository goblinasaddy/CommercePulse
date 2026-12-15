-- ============================================================================
-- CommercePulse - Olist Dimension & Reference Tables
-- Target DBMS: PostgreSQL 17
-- Execution Order: Run after 00_create_schema.sql
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. Product Categories (from product_category_name_translation.csv)
--    Note: `category_name_en` is nullable so that Portuguese categories present
--    in olist_products_dataset.csv but absent from the translation CSV
--    ('pc_gamer', 'portateis_cozinha_e_preparadores_de_alimentos') can still be
--    registered and maintain strict FK integrity with `olist.products`.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.product_categories (
    category_name       VARCHAR(64) NOT NULL,
    category_name_en    VARCHAR(64) NULL,
    CONSTRAINT pk_product_categories PRIMARY KEY (category_name),
    CONSTRAINT ck_product_categories_non_blank CHECK (btrim(category_name) <> '')
);

COMMENT ON TABLE olist.product_categories IS
    'Lookup table mapping Portuguese product category names to English translations.';

-- ----------------------------------------------------------------------------
-- 2. Geolocation Reference (from olist_geolocation_dataset.csv)
--    Note: Raw CSV contains 1,000,163 rows (261,831 exact duplicates) across
--    19,015 unique zip code prefixes. This table stores one deduplicated,
--    centroid-aggregated canonical row per 5-digit CEP prefix.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.geolocation (
    zip_code_prefix         CHAR(5)          NOT NULL,
    latitude                DOUBLE PRECISION NOT NULL,
    longitude               DOUBLE PRECISION NOT NULL,
    city                    VARCHAR(64)      NOT NULL,
    state                   CHAR(2)          NOT NULL,
    coordinate_sample_count INTEGER          NOT NULL DEFAULT 1,
    CONSTRAINT pk_geolocation PRIMARY KEY (zip_code_prefix),
    CONSTRAINT ck_geolocation_zip_format CHECK (zip_code_prefix ~ '^[0-9]{5}$'),
    CONSTRAINT ck_geolocation_lat_range CHECK (latitude BETWEEN -90.0 AND 90.0),
    CONSTRAINT ck_geolocation_lng_range CHECK (longitude BETWEEN -180.0 AND 180.0),
    CONSTRAINT ck_geolocation_state_format CHECK (state ~ '^[A-Z]{2}$'),
    CONSTRAINT ck_geolocation_sample_count CHECK (coordinate_sample_count >= 1)
);

COMMENT ON TABLE olist.geolocation IS
    'Deduplicated Brazilian 5-digit CEP prefix reference with centroid coordinates.';
COMMENT ON COLUMN olist.geolocation.zip_code_prefix IS
    'Zero-padded 5-digit Brazilian postal code prefix (source integers < 10000 must be left-padded).';

-- ----------------------------------------------------------------------------
-- 3. Customers (from olist_customers_dataset.csv)
--    Note: `customer_id` is an order-scoped customer snapshot (1:1 with orders),
--    whereas `customer_unique_id` identifies the underlying person across orders
--    (250 repeat customers changed zip code prefix across orders).
--    `zip_code_prefix` is intentionally a soft reference to `olist.geolocation`
--    because 157 customer zip prefixes (278 rows) do not exist in the raw
--    geolocation dataset.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.customers (
    customer_id         CHAR(32)    NOT NULL,
    customer_unique_id  CHAR(32)    NOT NULL,
    zip_code_prefix     CHAR(5)     NOT NULL,
    city                VARCHAR(64) NOT NULL,
    state               CHAR(2)     NOT NULL,
    CONSTRAINT pk_customers PRIMARY KEY (customer_id),
    CONSTRAINT ck_customers_id_format CHECK (customer_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT ck_customers_unique_id_format CHECK (customer_unique_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT ck_customers_zip_format CHECK (zip_code_prefix ~ '^[0-9]{5}$'),
    CONSTRAINT ck_customers_state_format CHECK (state ~ '^[A-Z]{2}$')
);

COMMENT ON TABLE olist.customers IS
    'Order-scoped customer records capturing location at time of order; customer_unique_id links repeat buyers.';

-- ----------------------------------------------------------------------------
-- 4. Sellers (from olist_sellers_dataset.csv)
--    Note: `zip_code_prefix` is a soft reference to `olist.geolocation` because
--    7 seller zip prefixes are absent from the raw geolocation dataset.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.sellers (
    seller_id       CHAR(32)    NOT NULL,
    zip_code_prefix CHAR(5)     NOT NULL,
    city            VARCHAR(64) NOT NULL,
    state           CHAR(2)     NOT NULL,
    CONSTRAINT pk_sellers PRIMARY KEY (seller_id),
    CONSTRAINT ck_sellers_id_format CHECK (seller_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT ck_sellers_zip_format CHECK (zip_code_prefix ~ '^[0-9]{5}$'),
    CONSTRAINT ck_sellers_state_format CHECK (state ~ '^[A-Z]{2}$')
);

COMMENT ON TABLE olist.sellers IS
    'Marketplace sellers fulfilling order line items.';

-- ----------------------------------------------------------------------------
-- 5. Products (from olist_products_dataset.csv)
--    Note: Fixes source column typos `product_name_lenght` and
--    `product_description_lenght`. Metadata (category, name/desc lengths,
--    photos) is NULL for 610 products; weight/dimensions are NULL for 2
--    products; weight is 0 for 4 products.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS olist.products (
    product_id                  CHAR(32)    NOT NULL,
    category_name               VARCHAR(64) NULL,
    product_name_length         SMALLINT    NULL,
    product_description_length  INTEGER     NULL,
    product_photos_qty          SMALLINT    NULL,
    product_weight_g            INTEGER     NULL,
    product_length_cm           SMALLINT    NULL,
    product_height_cm           SMALLINT    NULL,
    product_width_cm            SMALLINT    NULL,
    CONSTRAINT pk_products PRIMARY KEY (product_id),
    CONSTRAINT fk_products_category
        FOREIGN KEY (category_name)
        REFERENCES olist.product_categories (category_name)
        ON UPDATE CASCADE
        ON DELETE RESTRICT,
    CONSTRAINT ck_products_id_format CHECK (product_id ~ '^[0-9a-f]{32}$'),
    CONSTRAINT ck_products_name_length CHECK (product_name_length IS NULL OR product_name_length >= 0),
    CONSTRAINT ck_products_desc_length CHECK (product_description_length IS NULL OR product_description_length >= 0),
    CONSTRAINT ck_products_photos_qty CHECK (product_photos_qty IS NULL OR product_photos_qty >= 0),
    CONSTRAINT ck_products_weight_g CHECK (product_weight_g IS NULL OR product_weight_g >= 0),
    CONSTRAINT ck_products_length_cm CHECK (product_length_cm IS NULL OR product_length_cm > 0),
    CONSTRAINT ck_products_height_cm CHECK (product_height_cm IS NULL OR product_height_cm > 0),
    CONSTRAINT ck_products_width_cm CHECK (product_width_cm IS NULL OR product_width_cm > 0)
);

COMMENT ON TABLE olist.products IS
    'Product catalog with category reference and physical shipping dimensions.';
