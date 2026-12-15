-- ============================================================================
-- CommercePulse - Olist Schema Initialization
-- Target DBMS: PostgreSQL 17
-- Description: Creates the dedicated `olist` schema for normalized raw/core
--              e-commerce entities prior to analytical mart transformations.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS olist;

COMMENT ON SCHEMA olist IS
    'Normalized relational schema for the Brazilian E-Commerce Public Dataset by Olist.';
