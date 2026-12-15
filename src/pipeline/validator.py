"""Data validation and quarantine splitting prior to Bronze Parquet persistence."""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd


@dataclass(frozen=True)
class ValidationResult:
    """Separates valid records from rejected records with explicit reasons."""

    valid_df: pd.DataFrame
    rejected_df: pd.DataFrame


def validate_batch(
    table_name: str,
    df: pd.DataFrame,
    pk_columns: tuple[str, ...],
) -> ValidationResult:
    """Validate PKs and table-specific business invariants, quarantining invalid rows."""
    if df.empty:
        empty_rej = df.copy()
        empty_rej["_rejection_reason"] = pd.Series(dtype="string")
        return ValidationResult(valid_df=df.copy(), rejected_df=empty_rej)

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _flag(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        hit = mask.fillna(True)
        if hit.any():
            reasons = reasons.where(~hit, reasons.where(reasons == "", reasons + "; ") + msg)

    # 1. Primary keys must be non-null and non-blank
    for pk in pk_columns:
        col = df[pk]
        if pd.api.types.is_string_dtype(col) or col.dtype == object:
            _flag(col.isna() | (col.astype(str).str.strip() == ""), f"missing_pk:{pk}")
        else:
            _flag(col.isna(), f"missing_pk:{pk}")

    # 2. Table-specific checks
    if table_name == "orders":
        _flag(df["customer_id"].isna(), "missing_customer_id")
        _flag(df["order_purchase_timestamp"].isna(), "missing_order_purchase_timestamp")
        _flag(df["order_status"].isna(), "missing_order_status")
    elif table_name == "order_items":
        _flag(df["product_id"].isna() | df["seller_id"].isna(), "missing_product_or_seller")
        _flag(pd.to_numeric(df["price"], errors="coerce").fillna(-1) < 0, "negative_price")
        _flag(pd.to_numeric(df["freight_value"], errors="coerce").fillna(-1) < 0, "negative_freight")
    elif table_name == "order_payments":
        _flag(pd.to_numeric(df["payment_value"], errors="coerce").fillna(-1) < 0, "negative_payment_value")
        _flag(
            pd.to_numeric(df["payment_installments"], errors="coerce").fillna(-1) < 0,
            "negative_installments",
        )
    elif table_name == "order_reviews":
        score = pd.to_numeric(df["review_score"], errors="coerce")
        _flag(score.isna() | ~score.between(1, 5), "invalid_review_score")
    elif table_name == "geolocation":
        lat = pd.to_numeric(df["latitude"], errors="coerce")
        lng = pd.to_numeric(df["longitude"], errors="coerce")
        _flag(lat.isna() | ~lat.between(-90.0, 90.0), "invalid_latitude")
        _flag(lng.isna() | ~lng.between(-180.0, 180.0), "invalid_longitude")

    rejected_mask = reasons != ""
    valid_df = df.loc[~rejected_mask].copy().reset_index(drop=True)
    rejected_df = df.loc[rejected_mask].copy()
    rejected_df["_rejection_reason"] = reasons.loc[rejected_mask]
    rejected_df = rejected_df.reset_index(drop=True)

    return ValidationResult(valid_df=valid_df, rejected_df=rejected_df)
