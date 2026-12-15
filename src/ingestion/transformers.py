"""Pandas transformation and validation logic for each Olist CSV dataset."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

BRAZIL_TZ = "America/Sao_Paulo"


@dataclass(frozen=True)
class TransformedDataset:
    """Result of reading, cleaning, and validating one dataset before DB load."""

    table_name: str
    dataframe: pd.DataFrame
    pk_columns: tuple[str, ...]
    source_rows: int
    transform_failed_rows: int


@dataclass(frozen=True)
class TableSpec:
    """Ingestion specification binding a target table to its transformer."""

    table_name: str
    pk_columns: tuple[str, ...]
    transformer: Callable[[Path], TransformedDataset]


def _read_csv(file_path: Path, dtype: dict[str, object] | None = None) -> pd.DataFrame:
    if not file_path.exists():
        raise FileNotFoundError(f"Required source CSV not found: {file_path}")
    return pd.read_csv(file_path, dtype=dtype, encoding="utf-8")


def _normalize_zip_prefix(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    return cleaned.where(cleaned.isna(), cleaned.str.zfill(5))


def _clean_optional_text(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    return cleaned.mask(cleaned == "", pd.NA)


def _parse_sao_paulo_timestamps(
    series: pd.Series,
    col_name: str,
    required: bool,
) -> tuple[pd.Series, pd.Series]:
    """Parse naive Brazil timestamps into UTC-normalized timezone-aware datetimes.

    Returns (parsed_series, invalid_mask).
    """
    non_null_mask = series.notna()
    dt = pd.to_datetime(series, format="%Y-%m-%d %H:%M:%S", errors="coerce")
    invalid_mask = (non_null_mask & dt.isna()) | (dt.isna() if required else False)

    valid_dt = dt.mask(invalid_mask)
    localized = valid_dt.dt.tz_localize(
        BRAZIL_TZ,
        ambiguous=True,
        nonexistent="shift_forward",
    ).dt.tz_convert("UTC")

    if invalid_mask.any():
        logger.warning(
            "Column '%s' has %d invalid/missing timestamp row(s)",
            col_name,
            int(invalid_mask.sum()),
        )
    return localized, invalid_mask


def _parse_required_date(series: pd.Series, col_name: str) -> tuple[pd.Series, pd.Series]:
    dt = pd.to_datetime(series, errors="coerce")
    invalid_mask = dt.isna()
    if invalid_mask.any():
        logger.warning(
            "Column '%s' has %d invalid/missing date row(s)",
            col_name,
            int(invalid_mask.sum()),
        )
    return dt.dt.date, invalid_mask


def _to_nullable_int(series: pd.Series) -> pd.Series:
    numeric = pd.to_numeric(series, errors="coerce")
    return numeric.astype("Int64")


def _split_invalid_rows(
    df: pd.DataFrame,
    invalid_mask: pd.Series,
    table_name: str,
) -> tuple[pd.DataFrame, int]:
    failed_count = int(invalid_mask.sum())
    if failed_count > 0:
        logger.error(
            "Dropping %d invalid row(s) during '%s' transformation",
            failed_count,
            table_name,
        )
        df = df.loc[~invalid_mask].copy()
    return df.reset_index(drop=True), failed_count


def transform_product_categories(data_dir: Path) -> TransformedDataset:
    """Build complete Portuguese->English category lookup including untranslated categories."""
    trans_df = _read_csv(data_dir / "product_category_name_translation.csv")
    prod_df = _read_csv(
        data_dir / "olist_products_dataset.csv",
        dtype={"product_category_name": "string"},
    )
    source_rows = len(trans_df)

    trans_df = trans_df.rename(
        columns={
            "product_category_name": "category_name",
            "product_category_name_english": "category_name_en",
        }
    )
    trans_df["category_name"] = trans_df["category_name"].astype("string").str.strip()
    trans_df["category_name_en"] = _clean_optional_text(trans_df["category_name_en"])

    prod_cats = set(
        prod_df["product_category_name"].dropna().astype(str).str.strip().tolist()
    )
    known_cats = set(trans_df["category_name"].dropna().tolist())
    missing_cats = sorted(c for c in (prod_cats - known_cats) if c)

    if missing_cats:
        logger.info(
            "Seeding %d untranslated product categories from products CSV with NULL English name: %s",
            len(missing_cats),
            missing_cats,
        )
        extra_df = pd.DataFrame(
            {
                "category_name": pd.Series(missing_cats, dtype="string"),
                "category_name_en": pd.Series([pd.NA] * len(missing_cats), dtype="string"),
            }
        )
        trans_df = pd.concat([trans_df, extra_df], ignore_index=True)

    invalid_mask = trans_df["category_name"].isna() | (trans_df["category_name"] == "")
    clean_df, failed = _split_invalid_rows(trans_df, invalid_mask, "product_categories")
    clean_df = clean_df.drop_duplicates(subset=["category_name"]).reset_index(drop=True)

    return TransformedDataset(
        table_name="product_categories",
        dataframe=clean_df[["category_name", "category_name_en"]],
        pk_columns=("category_name",),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def _vectorized_mode(df: pd.DataFrame, key_col: str, val_col: str) -> pd.Series:
    counts = (
        df.groupby([key_col, val_col], sort=False)
        .size()
        .reset_index(name="_cnt")
        .sort_values([key_col, "_cnt", val_col], ascending=[True, False, True])
        .drop_duplicates(subset=[key_col], keep="first")
    )
    return counts.set_index(key_col)[val_col]


def transform_geolocation(data_dir: Path) -> TransformedDataset:
    """Deduplicate and aggregate raw geolocation samples to one centroid per zip prefix."""
    raw_df = _read_csv(
        data_dir / "olist_geolocation_dataset.csv",
        dtype={"geolocation_zip_code_prefix": "string"},
    )
    source_rows = len(raw_df)

    raw_df["zip_code_prefix"] = _normalize_zip_prefix(raw_df["geolocation_zip_code_prefix"])
    raw_df["city"] = (
        raw_df["geolocation_city"]
        .astype("string")
        .str.replace("%26apos%3b", "'", regex=False)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )
    raw_df["state"] = raw_df["geolocation_state"].astype("string").str.strip().str.upper()
    raw_df["latitude"] = pd.to_numeric(raw_df["geolocation_lat"], errors="coerce")
    raw_df["longitude"] = pd.to_numeric(raw_df["geolocation_lng"], errors="coerce")

    invalid_mask = (
        raw_df["zip_code_prefix"].isna()
        | ~raw_df["zip_code_prefix"].str.match(r"^[0-9]{5}$", na=False)
        | raw_df["latitude"].isna()
        | raw_df["longitude"].isna()
        | raw_df["city"].isna()
        | (raw_df["city"] == "")
        | ~raw_df["state"].str.match(r"^[A-Z]{2}$", na=False)
    )
    valid_df, failed = _split_invalid_rows(raw_df, invalid_mask, "geolocation")

    # Prefer coordinates within Brazil's bounding box when a zip prefix has valid in-country
    # samples; fall back to all samples for zip prefixes that only have out-of-bounds rows.
    in_brazil = valid_df["latitude"].between(-34.0, 6.0) & valid_df["longitude"].between(
        -75.0, -32.0
    )
    zips_with_in_brazil = set(valid_df.loc[in_brazil, "zip_code_prefix"].unique())
    use_for_centroid = in_brazil | ~valid_df["zip_code_prefix"].isin(zips_with_in_brazil)

    fallback_zips = sorted(set(valid_df["zip_code_prefix"].unique()) - zips_with_in_brazil)
    if fallback_zips:
        logger.warning(
            "%d zip prefix(es) have only out-of-Brazil coordinates and use fallback centroids: %s",
            len(fallback_zips),
            fallback_zips,
        )

    filtered_df = valid_df.loc[use_for_centroid]
    sample_counts = (
        valid_df.groupby("zip_code_prefix", sort=True)
        .size()
        .rename("coordinate_sample_count")
    )
    city_modes = _vectorized_mode(filtered_df, "zip_code_prefix", "city").rename("city")
    state_modes = _vectorized_mode(filtered_df, "zip_code_prefix", "state").rename("state")

    centroid_df = (
        filtered_df.groupby("zip_code_prefix", sort=True, as_index=False)
        .agg(latitude=("latitude", "mean"), longitude=("longitude", "mean"))
        .merge(city_modes, on="zip_code_prefix", how="left")
        .merge(state_modes, on="zip_code_prefix", how="left")
        .merge(sample_counts, on="zip_code_prefix", how="left")
    )
    centroid_df["coordinate_sample_count"] = centroid_df["coordinate_sample_count"].astype("Int64")

    logger.info(
        "Geolocation aggregated: %d raw rows -> %d unique zip prefixes",
        source_rows,
        len(centroid_df),
    )

    return TransformedDataset(
        table_name="geolocation",
        dataframe=centroid_df[
            ["zip_code_prefix", "latitude", "longitude", "city", "state", "coordinate_sample_count"]
        ],
        pk_columns=("zip_code_prefix",),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_customers(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(
        data_dir / "olist_customers_dataset.csv",
        dtype={"customer_zip_code_prefix": "string"},
    )
    source_rows = len(raw_df)

    df = pd.DataFrame(
        {
            "customer_id": raw_df["customer_id"].astype("string").str.strip(),
            "customer_unique_id": raw_df["customer_unique_id"].astype("string").str.strip(),
            "zip_code_prefix": _normalize_zip_prefix(raw_df["customer_zip_code_prefix"]),
            "city": raw_df["customer_city"].astype("string").str.strip(),
            "state": raw_df["customer_state"].astype("string").str.strip().str.upper(),
        }
    )

    invalid_mask = (
        df["customer_id"].isna()
        | df["customer_unique_id"].isna()
        | df["zip_code_prefix"].isna()
        | df["city"].isna()
        | df["state"].isna()
    )
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "customers")

    return TransformedDataset(
        table_name="customers",
        dataframe=clean_df,
        pk_columns=("customer_id",),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_sellers(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(
        data_dir / "olist_sellers_dataset.csv",
        dtype={"seller_zip_code_prefix": "string"},
    )
    source_rows = len(raw_df)

    df = pd.DataFrame(
        {
            "seller_id": raw_df["seller_id"].astype("string").str.strip(),
            "zip_code_prefix": _normalize_zip_prefix(raw_df["seller_zip_code_prefix"]),
            "city": raw_df["seller_city"].astype("string").str.strip(),
            "state": raw_df["seller_state"].astype("string").str.strip().str.upper(),
        }
    )

    invalid_mask = (
        df["seller_id"].isna()
        | df["zip_code_prefix"].isna()
        | df["city"].isna()
        | df["state"].isna()
    )
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "sellers")

    return TransformedDataset(
        table_name="sellers",
        dataframe=clean_df,
        pk_columns=("seller_id",),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_products(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(
        data_dir / "olist_products_dataset.csv",
        dtype={"product_category_name": "string"},
    )
    source_rows = len(raw_df)

    df = pd.DataFrame(
        {
            "product_id": raw_df["product_id"].astype("string").str.strip(),
            "category_name": _clean_optional_text(raw_df["product_category_name"]),
            "product_name_length": _to_nullable_int(raw_df["product_name_lenght"]),
            "product_description_length": _to_nullable_int(raw_df["product_description_lenght"]),
            "product_photos_qty": _to_nullable_int(raw_df["product_photos_qty"]),
            "product_weight_g": _to_nullable_int(raw_df["product_weight_g"]),
            "product_length_cm": _to_nullable_int(raw_df["product_length_cm"]),
            "product_height_cm": _to_nullable_int(raw_df["product_height_cm"]),
            "product_width_cm": _to_nullable_int(raw_df["product_width_cm"]),
        }
    )

    invalid_mask = df["product_id"].isna()
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "products")

    return TransformedDataset(
        table_name="products",
        dataframe=clean_df,
        pk_columns=("product_id",),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_orders(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(data_dir / "olist_orders_dataset.csv")
    source_rows = len(raw_df)

    purchase_ts, bad_purchase = _parse_sao_paulo_timestamps(
        raw_df["order_purchase_timestamp"], "order_purchase_timestamp", required=True
    )
    approved_ts, bad_approved = _parse_sao_paulo_timestamps(
        raw_df["order_approved_at"], "order_approved_at", required=False
    )
    carrier_ts, bad_carrier = _parse_sao_paulo_timestamps(
        raw_df["order_delivered_carrier_date"], "order_delivered_carrier_date", required=False
    )
    customer_ts, bad_customer = _parse_sao_paulo_timestamps(
        raw_df["order_delivered_customer_date"], "order_delivered_customer_date", required=False
    )
    est_date, bad_est = _parse_required_date(
        raw_df["order_estimated_delivery_date"], "order_estimated_delivery_date"
    )

    df = pd.DataFrame(
        {
            "order_id": raw_df["order_id"].astype("string").str.strip(),
            "customer_id": raw_df["customer_id"].astype("string").str.strip(),
            "order_status": raw_df["order_status"].astype("string").str.strip().str.lower(),
            "order_purchase_timestamp": purchase_ts,
            "order_approved_at": approved_ts,
            "order_delivered_carrier_date": carrier_ts,
            "order_delivered_customer_date": customer_ts,
            "order_estimated_delivery_date": est_date,
        }
    )

    invalid_mask = (
        df["order_id"].isna()
        | df["customer_id"].isna()
        | df["order_status"].isna()
        | bad_purchase
        | bad_approved
        | bad_carrier
        | bad_customer
        | bad_est
    )
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "orders")

    return TransformedDataset(
        table_name="orders",
        dataframe=clean_df,
        pk_columns=("order_id",),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_order_items(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(data_dir / "olist_order_items_dataset.csv")
    source_rows = len(raw_df)

    ship_ts, bad_ship = _parse_sao_paulo_timestamps(
        raw_df["shipping_limit_date"], "shipping_limit_date", required=True
    )
    item_seq = pd.to_numeric(raw_df["order_item_id"], errors="coerce")
    price = pd.to_numeric(raw_df["price"], errors="coerce").round(2)
    freight = pd.to_numeric(raw_df["freight_value"], errors="coerce").round(2)

    df = pd.DataFrame(
        {
            "order_id": raw_df["order_id"].astype("string").str.strip(),
            "order_item_id": item_seq.astype("Int64"),
            "product_id": raw_df["product_id"].astype("string").str.strip(),
            "seller_id": raw_df["seller_id"].astype("string").str.strip(),
            "shipping_limit_date": ship_ts,
            "price": price,
            "freight_value": freight,
        }
    )

    invalid_mask = (
        df["order_id"].isna()
        | df["order_item_id"].isna()
        | df["product_id"].isna()
        | df["seller_id"].isna()
        | bad_ship
        | df["price"].isna()
        | df["freight_value"].isna()
    )
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "order_items")

    return TransformedDataset(
        table_name="order_items",
        dataframe=clean_df,
        pk_columns=("order_id", "order_item_id"),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_order_payments(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(data_dir / "olist_order_payments_dataset.csv")
    source_rows = len(raw_df)

    seq = pd.to_numeric(raw_df["payment_sequential"], errors="coerce").astype("Int64")
    installments = pd.to_numeric(raw_df["payment_installments"], errors="coerce").astype("Int64")
    val = pd.to_numeric(raw_df["payment_value"], errors="coerce").round(2)

    df = pd.DataFrame(
        {
            "order_id": raw_df["order_id"].astype("string").str.strip(),
            "payment_sequential": seq,
            "payment_type": raw_df["payment_type"].astype("string").str.strip().str.lower(),
            "payment_installments": installments,
            "payment_value": val,
        }
    )

    invalid_mask = (
        df["order_id"].isna()
        | df["payment_sequential"].isna()
        | df["payment_type"].isna()
        | df["payment_installments"].isna()
        | df["payment_value"].isna()
    )
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "order_payments")

    return TransformedDataset(
        table_name="order_payments",
        dataframe=clean_df,
        pk_columns=("order_id", "payment_sequential"),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def transform_order_reviews(data_dir: Path) -> TransformedDataset:
    raw_df = _read_csv(data_dir / "olist_order_reviews_dataset.csv")
    source_rows = len(raw_df)

    creation_ts, bad_creation = _parse_sao_paulo_timestamps(
        raw_df["review_creation_date"], "review_creation_date", required=True
    )
    answer_ts, bad_answer = _parse_sao_paulo_timestamps(
        raw_df["review_answer_timestamp"], "review_answer_timestamp", required=True
    )
    score = pd.to_numeric(raw_df["review_score"], errors="coerce").astype("Int64")

    df = pd.DataFrame(
        {
            "review_id": raw_df["review_id"].astype("string").str.strip(),
            "order_id": raw_df["order_id"].astype("string").str.strip(),
            "review_score": score,
            "review_comment_title": _clean_optional_text(raw_df["review_comment_title"]),
            "review_comment_message": _clean_optional_text(raw_df["review_comment_message"]),
            "review_creation_date": creation_ts,
            "review_answer_timestamp": answer_ts,
        }
    )

    invalid_mask = (
        df["review_id"].isna()
        | df["order_id"].isna()
        | df["review_score"].isna()
        | bad_creation
        | bad_answer
    )
    clean_df, failed = _split_invalid_rows(df, invalid_mask, "order_reviews")

    return TransformedDataset(
        table_name="order_reviews",
        dataframe=clean_df,
        pk_columns=("review_id", "order_id"),
        source_rows=source_rows,
        transform_failed_rows=failed,
    )


def get_ordered_table_specs() -> list[TableSpec]:
    """Return ingestion specs ordered to satisfy all PostgreSQL foreign-key dependencies."""
    return [
        TableSpec("product_categories", ("category_name",), transform_product_categories),
        TableSpec("geolocation", ("zip_code_prefix",), transform_geolocation),
        TableSpec("customers", ("customer_id",), transform_customers),
        TableSpec("sellers", ("seller_id",), transform_sellers),
        TableSpec("products", ("product_id",), transform_products),
        TableSpec("orders", ("order_id",), transform_orders),
        TableSpec("order_items", ("order_id", "order_item_id"), transform_order_items),
        TableSpec("order_payments", ("order_id", "payment_sequential"), transform_order_payments),
        TableSpec("order_reviews", ("review_id", "order_id"), transform_order_reviews),
    ]
