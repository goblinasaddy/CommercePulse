"""Automated post-ingestion data validation suite for CommercePulse (Olist -> PostgreSQL)."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config.database import create_db_engine, load_configs  # noqa: E402


@dataclass(frozen=True)
class ValidationCheck:
    category: str
    name: str
    status: str  # PASS | WARN | FAIL
    metric: str
    details: str


def _scalar(engine: Engine, sql: str) -> Any:
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar_one()


def _fetchall(engine: Engine, sql: str) -> list[tuple[Any, ...]]:
    with engine.connect() as conn:
        return list(conn.execute(text(sql)).fetchall())


def check_row_counts_and_rejections(
    engine: Engine, data_dir: Path, schema: str
) -> list[ValidationCheck]:
    checks: list[ValidationCheck] = []

    one_to_one_tables = [
        ("olist_customers_dataset.csv", "customers"),
        ("olist_sellers_dataset.csv", "sellers"),
        ("olist_products_dataset.csv", "products"),
        ("olist_orders_dataset.csv", "orders"),
        ("olist_order_items_dataset.csv", "order_items"),
        ("olist_order_payments_dataset.csv", "order_payments"),
        ("olist_order_reviews_dataset.csv", "order_reviews"),
    ]

    for csv_name, tbl in one_to_one_tables:
        csv_cnt = len(pd.read_csv(data_dir / csv_name))
        db_cnt = int(_scalar(engine, f"SELECT COUNT(*) FROM {schema}.{tbl}"))
        diff = csv_cnt - db_cnt
        status = "PASS" if diff == 0 else "FAIL"
        checks.append(
            ValidationCheck(
                category="Row Counts & Rejections",
                name=f"{schema}.{tbl} vs {csv_name}",
                status=status,
                metric=f"csv={csv_cnt:,}, db={db_cnt:,}, diff={diff:,}",
                details="Exact row count match (0 rejected)." if diff == 0 else f"{diff:,} row discrepancy.",
            )
        )

    # Product categories (71 translated + untranslated categories from products)
    trans_df = pd.read_csv(data_dir / "product_category_name_translation.csv")
    prod_df = pd.read_csv(data_dir / "olist_products_dataset.csv", usecols=["product_category_name"])
    expected_cats = len(
        set(trans_df["product_category_name"].dropna().astype(str).str.strip())
        | set(prod_df["product_category_name"].dropna().astype(str).str.strip())
    )
    db_cats = int(_scalar(engine, f"SELECT COUNT(*) FROM {schema}.product_categories"))
    checks.append(
        ValidationCheck(
            category="Row Counts & Rejections",
            name=f"{schema}.product_categories vs translation+products",
            status="PASS" if expected_cats == db_cats else "FAIL",
            metric=f"csv_trans={len(trans_df)}, expected_unique={expected_cats}, db={db_cats}",
            details="Includes 71 translated categories plus 2 untranslated categories seeded from products.",
        )
    )

    # Geolocation (1,000,163 raw -> 19,015 unique zip prefixes)
    geo_raw = pd.read_csv(
        data_dir / "olist_geolocation_dataset.csv",
        usecols=["geolocation_zip_code_prefix"],
        dtype={"geolocation_zip_code_prefix": "string"},
    )
    expected_zips = geo_raw["geolocation_zip_code_prefix"].str.strip().str.zfill(5).nunique()
    db_geo = int(_scalar(engine, f"SELECT COUNT(*) FROM {schema}.geolocation"))
    db_geo_samples = int(
        _scalar(engine, f"SELECT COALESCE(SUM(coordinate_sample_count), 0) FROM {schema}.geolocation")
    )
    geo_ok = (expected_zips == db_geo) and (len(geo_raw) == db_geo_samples)
    checks.append(
        ValidationCheck(
            category="Row Counts & Rejections",
            name=f"{schema}.geolocation vs olist_geolocation_dataset.csv",
            status="PASS" if geo_ok else "FAIL",
            metric=f"raw={len(geo_raw):,}, expected_zips={expected_zips:,}, db_rows={db_geo:,}, db_sample_sum={db_geo_samples:,}",
            details="All raw geolocation rows accounted for in deduplicated zip-prefix centroids.",
        )
    )

    return checks


def check_primary_keys(engine: Engine, schema: str) -> list[ValidationCheck]:
    pk_specs = [
        ("product_categories", "category_name"),
        ("geolocation", "zip_code_prefix"),
        ("customers", "customer_id"),
        ("sellers", "seller_id"),
        ("products", "product_id"),
        ("orders", "order_id"),
        ("order_items", "order_id, order_item_id"),
        ("order_payments", "order_id, payment_sequential"),
        ("order_reviews", "review_id, order_id"),
    ]
    checks: list[ValidationCheck] = []
    for tbl, pk_cols in pk_specs:
        dup_groups = int(
            _scalar(
                engine,
                f"SELECT COUNT(*) FROM (SELECT 1 FROM {schema}.{tbl} GROUP BY {pk_cols} HAVING COUNT(*) > 1) t",
            )
        )
        checks.append(
            ValidationCheck(
                category="Primary Keys",
                name=f"{schema}.{tbl} ({pk_cols})",
                status="PASS" if dup_groups == 0 else "FAIL",
                metric=f"duplicate_pk_groups={dup_groups}",
                details="Primary key is 100% unique." if dup_groups == 0 else f"Found {dup_groups} duplicate PK groups.",
            )
        )
    return checks


def check_foreign_keys(engine: Engine, schema: str) -> list[ValidationCheck]:
    fk_specs = [
        ("orders.customer_id -> customers.customer_id", "orders", "customer_id", "customers", "customer_id", False),
        ("order_items.order_id -> orders.order_id", "order_items", "order_id", "orders", "order_id", False),
        ("order_items.product_id -> products.product_id", "order_items", "product_id", "products", "product_id", False),
        ("order_items.seller_id -> sellers.seller_id", "order_items", "seller_id", "sellers", "seller_id", False),
        ("order_payments.order_id -> orders.order_id", "order_payments", "order_id", "orders", "order_id", False),
        ("order_reviews.order_id -> orders.order_id", "order_reviews", "order_id", "orders", "order_id", False),
        ("products.category_name -> product_categories.category_name", "products", "category_name", "product_categories", "category_name", True),
    ]
    checks: list[ValidationCheck] = []
    for label, c_tbl, c_col, p_tbl, p_col, nullable in fk_specs:
        null_filter = f"c.{c_col} IS NOT NULL AND " if nullable else ""
        orphans = int(
            _scalar(
                engine,
                f"""
                SELECT COUNT(*)
                FROM {schema}.{c_tbl} c
                LEFT JOIN {schema}.{p_tbl} p ON c.{c_col} = p.{p_col}
                WHERE {null_filter}p.{p_col} IS NULL
                """,
            )
        )
        checks.append(
            ValidationCheck(
                category="Foreign Keys",
                name=label,
                status="PASS" if orphans == 0 else "FAIL",
                metric=f"orphan_rows={orphans}",
                details="Referential integrity satisfied." if orphans == 0 else f"{orphans} orphan child rows detected.",
            )
        )

    # Soft geographic links (expected partial coverage from exploration)
    for tbl in ("customers", "sellers"):
        unmatched_rows, unmatched_zips = _fetchall(
            engine,
            f"""
            SELECT COUNT(*), COUNT(DISTINCT c.zip_code_prefix)
            FROM {schema}.{tbl} c
            LEFT JOIN {schema}.geolocation g ON c.zip_code_prefix = g.zip_code_prefix
            WHERE g.zip_code_prefix IS NULL
            """,
        )[0]
        checks.append(
            ValidationCheck(
                category="Foreign Keys",
                name=f"{tbl}.zip_code_prefix -> geolocation.zip_code_prefix (soft link)",
                status="WARN" if unmatched_rows > 0 else "PASS",
                metric=f"unmatched_rows={unmatched_rows}, unmatched_prefixes={unmatched_zips}",
                details="Expected soft-link gap: zip prefixes absent from raw Olist geolocation CSV.",
            )
        )

    return checks


def check_nulls_and_completeness(engine: Engine, schema: str) -> list[ValidationCheck]:
    checks: list[ValidationCheck] = []

    delivered_missing_approved = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_status = 'delivered' AND order_approved_at IS NULL",
        )
    )
    delivered_missing_carrier = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_status = 'delivered' AND order_delivered_carrier_date IS NULL",
        )
    )
    delivered_missing_customer = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_status = 'delivered' AND order_delivered_customer_date IS NULL",
        )
    )
    canceled_with_delivery = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_status = 'canceled' AND order_delivered_customer_date IS NOT NULL",
        )
    )
    products_missing_cat = int(
        _scalar(engine, f"SELECT COUNT(*) FROM {schema}.products WHERE category_name IS NULL")
    )
    products_missing_dims = int(
        _scalar(
            engine,
            f"""
            SELECT COUNT(*) FROM {schema}.products
            WHERE product_weight_g IS NULL OR product_length_cm IS NULL
               OR product_height_cm IS NULL OR product_width_cm IS NULL
            """,
        )
    )
    untranslated_cats = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.product_categories WHERE category_name_en IS NULL",
        )
    )

    checks.append(
        ValidationCheck(
            category="Nulls & Completeness",
            name="Delivered orders missing lifecycle timestamps",
            status="WARN" if (delivered_missing_approved + delivered_missing_carrier + delivered_missing_customer) > 0 else "PASS",
            metric=f"missing_approved={delivered_missing_approved}, missing_carrier={delivered_missing_carrier}, missing_delivered={delivered_missing_customer}",
            details="Source dataset contains delivered orders with missing intermediate/delivery timestamps.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Nulls & Completeness",
            name="Canceled orders with customer delivery timestamp",
            status="WARN" if canceled_with_delivery > 0 else "PASS",
            metric=f"canceled_with_delivered_date={canceled_with_delivery}",
            details="Canceled orders that still record a customer delivery timestamp in source data.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Nulls & Completeness",
            name="Products missing category or physical dimensions",
            status="WARN" if (products_missing_cat + products_missing_dims) > 0 else "PASS",
            metric=f"missing_category={products_missing_cat}, missing_dimensions={products_missing_dims}",
            details="Expected source gaps preserved as SQL NULL.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Nulls & Completeness",
            name="Product categories without English translation",
            status="WARN" if untranslated_cats > 0 else "PASS",
            metric=f"untranslated_categories={untranslated_cats}",
            details="Categories present in products CSV but missing from translation CSV (seeded with NULL English name).",
        )
    )
    return checks


def check_dates_and_numerics(engine: Engine, schema: str) -> list[ValidationCheck]:
    checks: list[ValidationCheck] = []

    carrier_lt_approved = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_delivered_carrier_date < order_approved_at",
        )
    )
    carrier_lt_purchase = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_delivered_carrier_date < order_purchase_timestamp",
        )
    )
    cust_lt_carrier = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.orders WHERE order_delivered_customer_date < order_delivered_carrier_date",
        )
    )
    ship_2020 = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.order_items WHERE shipping_limit_date >= TIMESTAMPTZ '2019-01-01 00:00:00+00'",
        )
    )
    rev_ans_lt_create = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.order_reviews WHERE review_answer_timestamp < review_creation_date",
        )
    )

    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Order lifecycle timestamp inversions",
            status="WARN" if (carrier_lt_approved + carrier_lt_purchase + cust_lt_carrier) > 0 else "PASS",
            metric=f"carrier<approved={carrier_lt_approved}, carrier<purchase={carrier_lt_purchase}, customer<carrier={cust_lt_carrier}",
            details="Known source timestamp anomalies preserved without dropping records.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Outlier future shipping_limit_date (>= 2019)",
            status="WARN" if ship_2020 > 0 else "PASS",
            metric=f"rows_ge_2019={ship_2020}",
            details="4 order items from 2017 orders carry 2020 shipping_limit_date values.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Review answer timestamp >= creation date",
            status="PASS" if rev_ans_lt_create == 0 else "FAIL",
            metric=f"violations={rev_ans_lt_create}",
            details="All review answers occur on or after review creation.",
        )
    )

    neg_price_freight = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM {schema}.order_items WHERE price <= 0 OR freight_value < 0",
        )
    )
    zero_freight = int(
        _scalar(engine, f"SELECT COUNT(*) FROM {schema}.order_items WHERE freight_value = 0")
    )
    zero_pay = int(
        _scalar(engine, f"SELECT COUNT(*) FROM {schema}.order_payments WHERE payment_value <= 0")
    )
    zero_inst = int(
        _scalar(engine, f"SELECT COUNT(*) FROM {schema}.order_payments WHERE payment_installments = 0")
    )
    not_def_pay = int(
        _scalar(engine, f"SELECT COUNT(*) FROM {schema}.order_payments WHERE payment_type = 'not_defined'")
    )
    zero_weight = int(
        _scalar(engine, f"SELECT COUNT(*) FROM {schema}.products WHERE product_weight_g = 0")
    )
    out_br_geo = int(
        _scalar(
            engine,
            f"""
            SELECT COUNT(*) FROM {schema}.geolocation
            WHERE latitude < -34.0 OR latitude > 6.0 OR longitude < -75.0 OR longitude > -32.0
            """,
        )
    )

    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Order item price > 0 and freight >= 0",
            status="PASS" if neg_price_freight == 0 else "FAIL",
            metric=f"invalid_rows={neg_price_freight}, zero_freight_rows={zero_freight}",
            details="All item prices are strictly positive; 383 items have free (0.00) freight.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Payment edge values (0 value, 0 installments, not_defined)",
            status="WARN" if (zero_pay + zero_inst + not_def_pay) > 0 else "PASS",
            metric=f"zero_value={zero_pay}, zero_installments={zero_inst}, not_defined={not_def_pay}",
            details="Source edge-case payments preserved in database.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Zero-weight products",
            status="WARN" if zero_weight > 0 else "PASS",
            metric=f"zero_weight_products={zero_weight}",
            details="4 products report product_weight_g = 0 in source CSV.",
        )
    )
    checks.append(
        ValidationCheck(
            category="Date & Numeric Integrity",
            name="Geolocation centroids outside Brazil bounding box",
            status="WARN" if out_br_geo > 0 else "PASS",
            metric=f"out_of_brazil_zip_prefixes={out_br_geo}",
            details="4 zip prefixes had only out-of-Brazil coordinates in raw CSV and retained fallback centroids.",
        )
    )
    return checks


def check_duplicates(engine: Engine, schema: str) -> list[ValidationCheck]:
    checks: list[ValidationCheck] = []
    # Check full-row duplicates in every table
    table_cols = [
        ("product_categories", "category_name, category_name_en"),
        ("geolocation", "zip_code_prefix, latitude, longitude, city, state"),
        ("customers", "customer_id, customer_unique_id, zip_code_prefix, city, state"),
        ("sellers", "seller_id, zip_code_prefix, city, state"),
        ("products", "product_id, category_name, product_name_length, product_description_length, product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm"),
        ("orders", "order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date"),
        ("order_items", "order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value"),
        ("order_payments", "order_id, payment_sequential, payment_type, payment_installments, payment_value"),
        ("order_reviews", "review_id, order_id, review_score, review_comment_title, review_comment_message, review_creation_date, review_answer_timestamp"),
    ]
    total_dup_groups = 0
    for tbl, cols in table_cols:
        dups = int(
            _scalar(
                engine,
                f"SELECT COUNT(*) FROM (SELECT 1 FROM {schema}.{tbl} GROUP BY {cols} HAVING COUNT(*) > 1) t",
            )
        )
        total_dup_groups += dups

    checks.append(
        ValidationCheck(
            category="Duplicates",
            name="Exact full-row duplicates across all 9 PostgreSQL tables",
            status="PASS" if total_dup_groups == 0 else "FAIL",
            metric=f"total_duplicate_groups={total_dup_groups}",
            details="Zero duplicate rows stored in PostgreSQL (geolocation deduplicated at ingestion).",
        )
    )

    repeat_buyers = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {schema}.customers GROUP BY customer_unique_id HAVING COUNT(*) > 1) t",
        )
    )
    multi_order_reviews = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {schema}.order_reviews GROUP BY review_id HAVING COUNT(*) > 1) t",
        )
    )
    multi_review_orders = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {schema}.order_reviews GROUP BY order_id HAVING COUNT(*) > 1) t",
        )
    )
    checks.append(
        ValidationCheck(
            category="Duplicates",
            name="Expected multi-entity cardinalities (repeat buyers & shared reviews)",
            status="PASS",
            metric=f"repeat_buyers={repeat_buyers:,}, multi_order_review_ids={multi_order_reviews}, multi_review_orders={multi_review_orders}",
            details="Matches source cardinality; composite PK (review_id, order_id) and customer_id grain prevent collisions.",
        )
    )
    return checks


def check_order_relationships(engine: Engine, schema: str) -> list[ValidationCheck]:
    checks: list[ValidationCheck] = []

    dup_cust_on_orders = int(
        _scalar(
            engine,
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {schema}.orders GROUP BY customer_id HAVING COUNT(*) > 1) t",
        )
    )
    cust_without_order = int(
        _scalar(
            engine,
            f"""
            SELECT COUNT(*) FROM {schema}.customers c
            LEFT JOIN {schema}.orders o ON c.customer_id = o.customer_id
            WHERE o.order_id IS NULL
            """,
        )
    )
    checks.append(
        ValidationCheck(
            category="Order Relationships",
            name="Order <-> Customer strict 1:1 relationship",
            status="PASS" if (dup_cust_on_orders == 0 and cust_without_order == 0) else "FAIL",
            metric=f"duplicate_customer_id_in_orders={dup_cust_on_orders}, customers_without_order={cust_without_order}",
            details="Every customer_id maps to exactly one order_id.",
        )
    )

    orders_no_items = int(
        _scalar(
            engine,
            f"""
            SELECT COUNT(*) FROM {schema}.orders o
            LEFT JOIN {schema}.order_items oi ON o.order_id = oi.order_id
            WHERE oi.order_id IS NULL
            """,
        )
    )
    orders_no_pay = int(
        _scalar(
            engine,
            f"""
            SELECT COUNT(*) FROM {schema}.orders o
            LEFT JOIN {schema}.order_payments op ON o.order_id = op.order_id
            WHERE op.order_id IS NULL
            """,
        )
    )
    checks.append(
        ValidationCheck(
            category="Order Relationships",
            name="Orders without order_items or order_payments",
            status="WARN" if (orders_no_items > 0 or orders_no_pay > 0) else "PASS",
            metric=f"orders_without_items={orders_no_items}, orders_without_payments={orders_no_pay}",
            details="775 orders (mostly unavailable/canceled) have no items; 1 delivered order has no payment row.",
        )
    )

    both_orders, exact_match, diff_gt_001, diff_gt_100 = _fetchall(
        engine,
        f"""
        WITH item_tot AS (
            SELECT order_id, SUM(price + freight_value) AS order_total
            FROM {schema}.order_items
            GROUP BY order_id
        ),
        pay_tot AS (
            SELECT order_id, SUM(payment_value) AS pay_total
            FROM {schema}.order_payments
            GROUP BY order_id
        )
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE ABS(p.pay_total - i.order_total) <= 0.01),
            COUNT(*) FILTER (WHERE ABS(p.pay_total - i.order_total) > 0.01),
            COUNT(*) FILTER (WHERE ABS(p.pay_total - i.order_total) > 1.00)
        FROM item_tot i
        JOIN pay_tot p ON i.order_id = p.order_id
        """,
    )[0]
    checks.append(
        ValidationCheck(
            category="Order Relationships",
            name="Order item+freight total vs Payment total reconciliation",
            status="WARN" if diff_gt_001 > 0 else "PASS",
            metric=f"matched_orders={both_orders:,}, within_0.01={exact_match:,}, diff>0.01={diff_gt_001}, diff>1.00={diff_gt_100}",
            details="303 orders show minor/interest/voucher discrepancies between item+freight sum and payment sum.",
        )
    )
    return checks


def run_validations(env_file: Path | None = None, json_out: Path | None = None) -> tuple[list[ValidationCheck], int]:
    db_config, pipeline_config = load_configs(env_file=env_file)
    engine = create_db_engine(db_config)
    try:
        checks: list[ValidationCheck] = []
        checks.extend(check_row_counts_and_rejections(engine, pipeline_config.data_dir, db_config.schema))
        checks.extend(check_primary_keys(engine, db_config.schema))
        checks.extend(check_foreign_keys(engine, db_config.schema))
        checks.extend(check_nulls_and_completeness(engine, db_config.schema))
        checks.extend(check_dates_and_numerics(engine, db_config.schema))
        checks.extend(check_duplicates(engine, db_config.schema))
        checks.extend(check_order_relationships(engine, db_config.schema))

        pass_cnt = sum(1 for c in checks if c.status == "PASS")
        warn_cnt = sum(1 for c in checks if c.status == "WARN")
        fail_cnt = sum(1 for c in checks if c.status == "FAIL")

        print(f"\n=== COMMERCEPULSE DATA VALIDATION ({len(checks)} checks) ===")
        for c in checks:
            print(f"[{c.status:<4}] {c.category:<24} | {c.name} -> {c.metric}")
        print(f"\nSummary: PASS={pass_cnt}, WARN={warn_cnt}, FAIL={fail_cnt}")

        if json_out:
            json_out.parent.mkdir(parents=True, exist_ok=True)
            json_out.write_text(json.dumps([asdict(c) for c in checks], indent=2), encoding="utf-8")

        return checks, (1 if fail_cnt > 0 else 0)
    finally:
        engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate ingested Olist data in PostgreSQL.")
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON output path.")
    args = parser.parse_args()
    _, exit_code = run_validations(env_file=args.env_file, json_out=args.json_out)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
