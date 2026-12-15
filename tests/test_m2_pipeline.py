"""Unit and integration-style tests for CommercePulse M2 incremental batch pipeline."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pandas as pd
import pytest
from botocore.exceptions import ClientError
from sqlalchemy.exc import OperationalError

from src.pipeline.extractor import SourceTableSpec, build_extraction_query
from src.pipeline.parquet_writer import write_bronze_parquet, write_quarantine_parquet
from src.pipeline.retry import execute_with_retry
from src.pipeline.run_batch import _process_table
from src.pipeline.validator import validate_batch
from src.pipeline.watermark import (
    WatermarkState,
    compute_extraction_window,
    compute_next_watermark,
)


class InMemoryMinIO:
    """In-memory stand-in for MinIOClient storing Parquet DataFrames by S3 key."""

    def __init__(self) -> None:
        self.objects: dict[str, pd.DataFrame] = {}

    def read_parquet_if_exists(self, key: str) -> pd.DataFrame | None:
        df = self.objects.get(key)
        return df.copy() if df is not None else None

    def write_parquet(self, key: str, df: pd.DataFrame) -> int:
        self.objects[key] = df.copy()
        return len(df) * 100


# ---------------------------------------------------------------------------
# 1. Watermark calculation tests
# ---------------------------------------------------------------------------
def test_compute_extraction_window_initial_and_lookback():
    init_win = compute_extraction_window(None, lookback_days=7)
    assert init_win.window_start_ts is None
    assert init_win.is_backfill is False

    prev = WatermarkState(
        table_name="orders",
        extraction_strategy="incremental",
        watermark_ts=datetime(2018, 8, 10, 12, 0, 0, tzinfo=timezone.utc),
        watermark_id="abc123",
    )
    lb_win = compute_extraction_window(prev, lookback_days=7)
    assert lb_win.window_start_ts == datetime(2018, 8, 3, 12, 0, 0, tzinfo=timezone.utc)
    assert lb_win.use_tie_breaker is False
    assert lb_win.is_backfill is False

    strict_win = compute_extraction_window(prev, lookback_days=0)
    assert strict_win.window_start_ts == prev.watermark_ts
    assert strict_win.window_start_id == "abc123"
    assert strict_win.use_tie_breaker is True


def test_compute_extraction_window_backfill_and_validation():
    start = datetime(2018, 1, 1, tzinfo=timezone.utc)
    end = datetime(2018, 1, 7, tzinfo=timezone.utc)
    bf_win = compute_extraction_window(None, backfill_start=start, backfill_end=end)
    assert bf_win.is_backfill is True
    assert bf_win.window_start_ts == start
    assert bf_win.window_end_ts == end

    with pytest.raises(ValueError):
        compute_extraction_window(None, backfill_start=end, backfill_end=start)


def test_compute_next_watermark_advances_and_never_regresses():
    prev = WatermarkState(
        table_name="orders",
        extraction_strategy="incremental",
        watermark_ts=datetime(2018, 8, 10, 12, 0, 0, tzinfo=timezone.utc),
        watermark_id="b" * 32,
    )
    df_newer = pd.DataFrame(
        {
            "order_purchase_timestamp": [
                datetime(2018, 8, 10, 12, 0, 0, tzinfo=timezone.utc),
                datetime(2018, 8, 11, 9, 0, 0, tzinfo=timezone.utc),
                datetime(2018, 8, 11, 9, 0, 0, tzinfo=timezone.utc),
            ],
            "order_id": ["a" * 32, "c" * 32, "d" * 32],
        }
    )
    next_ts, next_id = compute_next_watermark(
        df_newer, ts_col="order_purchase_timestamp", id_col="order_id", prev_watermark=prev
    )
    assert next_ts == datetime(2018, 8, 11, 9, 0, 0, tzinfo=timezone.utc)
    assert next_id == "d" * 32

    # Older batch must not regress watermark
    df_older = pd.DataFrame(
        {
            "order_purchase_timestamp": [datetime(2018, 8, 5, 0, 0, 0, tzinfo=timezone.utc)],
            "order_id": ["f" * 32],
        }
    )
    kept_ts, kept_id = compute_next_watermark(
        df_older, ts_col="order_purchase_timestamp", id_col="order_id", prev_watermark=prev
    )
    assert kept_ts == prev.watermark_ts
    assert kept_id == prev.watermark_id


# ---------------------------------------------------------------------------
# 2. Incremental extraction SQL tests
# ---------------------------------------------------------------------------
def test_build_extraction_query_tie_breaker_and_dependent_join():
    orders_spec = SourceTableSpec(
        "orders", "incremental", ("order_id",), "order_purchase_timestamp", "order_id", False
    )
    prev = WatermarkState(
        "orders", "incremental", datetime(2018, 8, 10, 12, 0, 0, tzinfo=timezone.utc), "id1"
    )
    win = compute_extraction_window(prev, lookback_days=0)
    sql, params = build_extraction_query(orders_spec, "olist", win)
    assert "order_purchase_timestamp > :start_ts" in sql
    assert "order_purchase_timestamp = :start_ts AND order_id > :start_id" in sql
    assert params["start_id"] == "id1"

    items_spec = SourceTableSpec(
        "order_items",
        "incremental",
        ("order_id", "order_item_id"),
        "_order_purchase_timestamp",
        "order_id",
        True,
        ("_order_purchase_timestamp",),
    )
    item_sql, _ = build_extraction_query(items_spec, "olist", win)
    assert "INNER JOIN olist.orders o ON c.order_id = o.order_id" in item_sql
    assert "o.order_purchase_timestamp AS _order_purchase_timestamp" in item_sql


# ---------------------------------------------------------------------------
# 3. Duplicate handling & MinIO Parquet writing tests
# ---------------------------------------------------------------------------
def test_bronze_parquet_writer_deduplicates_overlapping_runs():
    minio = InMemoryMinIO()
    ts1 = datetime(2018, 8, 10, 10, 0, 0, tzinfo=timezone.utc)
    df1 = pd.DataFrame(
        {
            "order_id": ["ord1", "ord2"],
            "order_status": ["processing", "shipped"],
            "order_purchase_timestamp": [ts1, ts1],
        }
    )
    stats1 = write_bronze_parquet(
        minio,  # type: ignore[arg-type]
        table_name="orders",
        df=df1,
        pk_columns=("order_id",),
        partition_ts_col="order_purchase_timestamp",
        run_id="run-1",
        ingested_at=datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone.utc),
    )
    assert stats1.partitions_written == 1
    part_key = "bronze/olist/orders/year=2018/month=08/day=10/data.parquet"
    assert part_key in minio.objects
    assert len(minio.objects[part_key]) == 2

    # Overlapping rerun updates ord1 and adds ord3 without duplicating ord2
    df2 = pd.DataFrame(
        {
            "order_id": ["ord1", "ord2", "ord3"],
            "order_status": ["delivered", "shipped", "created"],
            "order_purchase_timestamp": [ts1, ts1, ts1],
        }
    )
    write_bronze_parquet(
        minio,  # type: ignore[arg-type]
        table_name="orders",
        df=df2,
        pk_columns=("order_id",),
        partition_ts_col="order_purchase_timestamp",
        run_id="run-2",
        ingested_at=datetime(2026, 12, 15, 1, 0, 0, tzinfo=timezone.utc),
    )
    stored = minio.objects[part_key]
    assert len(stored) == 3
    assert stored["order_id"].is_unique
    assert stored.loc[stored["order_id"] == "ord1", "order_status"].iloc[0] == "delivered"
    assert "_ingested_at" in stored.columns
    assert "_source_table" in stored.columns
    assert "_pipeline_run_id" in stored.columns


# ---------------------------------------------------------------------------
# 4. Retry behavior tests
# ---------------------------------------------------------------------------
def test_execute_with_retry_recovers_and_stops_on_non_retryable():
    attempts = {"n": 0}

    def _flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise OperationalError("stmt", {}, Exception("transient"))
        return "ok"

    assert (
        execute_with_retry(_flaky, operation_name="flaky", max_retries=3, base_delay_seconds=0.0)
        == "ok"
    )
    assert attempts["n"] == 3

    def _denied():
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Forbidden"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "GetObject",
        )

    with pytest.raises(ClientError):
        execute_with_retry(_denied, operation_name="denied", max_retries=3, base_delay_seconds=0.0)


# ---------------------------------------------------------------------------
# 5. Data validation & quarantine tests
# ---------------------------------------------------------------------------
def test_validate_batch_and_quarantine():
    df = pd.DataFrame(
        {
            "order_id": ["o1", "o2", None],
            "order_item_id": [1, 1, 1],
            "product_id": ["p1", "p2", "p3"],
            "seller_id": ["s1", "s2", "s3"],
            "price": [10.0, -5.0, 20.0],
            "freight_value": [2.0, 1.0, 1.0],
        }
    )
    res = validate_batch("order_items", df, ("order_id", "order_item_id"))
    assert len(res.valid_df) == 1
    assert res.valid_df.iloc[0]["order_id"] == "o1"
    assert len(res.rejected_df) == 2
    assert "negative_price" in res.rejected_df.iloc[0]["_rejection_reason"]
    assert "missing_pk:order_id" in res.rejected_df.iloc[1]["_rejection_reason"]

    minio = InMemoryMinIO()
    q_key = write_quarantine_parquet(
        minio,  # type: ignore[arg-type]
        table_name="order_items",
        rejected_df=res.rejected_df,
        run_id="run-q",
        ingested_at=datetime(2026, 12, 15, tzinfo=timezone.utc),
    )
    assert q_key is not None and q_key in minio.objects
    assert len(minio.objects[q_key]) == 2


# ---------------------------------------------------------------------------
# 6. Failed execution & watermark advancement tests
# ---------------------------------------------------------------------------
def test_failed_execution_does_not_advance_watermark(monkeypatch):
    spec = SourceTableSpec(
        "orders", "incremental", ("order_id",), "order_purchase_timestamp", "order_id", False
    )
    prev_wm = WatermarkState(
        "orders", "incremental", datetime(2018, 8, 1, tzinfo=timezone.utc), "old_id"
    )
    meta = MagicMock()
    meta.get_watermark.return_value = prev_wm

    sample_df = pd.DataFrame(
        {
            "order_id": ["o_new"],
            "customer_id": ["c_new"],
            "order_status": ["delivered"],
            "order_purchase_timestamp": [datetime(2018, 8, 5, tzinfo=timezone.utc)],
        }
    )
    monkeypatch.setattr("src.pipeline.run_batch.extract_table", lambda *a, **kw: sample_df)

    broken_minio = MagicMock()
    broken_minio.read_parquet_if_exists.return_value = None
    broken_minio.write_parquet.side_effect = ConnectionError("MinIO unreachable")

    res = _process_table(
        spec=spec,
        schema="olist",
        run_id="00000000-0000-0000-0000-000000000001",
        engine=MagicMock(),
        minio_client=broken_minio,
        metadata_store=meta,
        lookback_days=7,
        max_retries=1,
        retry_delay_seconds=0.0,
        backfill_start=None,
        backfill_end=None,
        max_ts=None,
    )
    assert res.status == "FAILED"
    meta.fail_run.assert_called_once()
    meta.upsert_watermark.assert_not_called()


def test_successful_incremental_advances_watermark_and_backfill_does_not(monkeypatch):
    spec = SourceTableSpec(
        "orders", "incremental", ("order_id",), "order_purchase_timestamp", "order_id", False
    )
    prev_wm = WatermarkState(
        "orders", "incremental", datetime(2018, 8, 1, tzinfo=timezone.utc), "old_id"
    )
    meta = MagicMock()
    meta.get_watermark.return_value = prev_wm

    new_ts = datetime(2018, 8, 12, 15, 30, 0, tzinfo=timezone.utc)
    sample_df = pd.DataFrame(
        {
            "order_id": ["o_new"],
            "customer_id": ["c_new"],
            "order_status": ["delivered"],
            "order_purchase_timestamp": [new_ts],
        }
    )
    monkeypatch.setattr("src.pipeline.run_batch.extract_table", lambda *a, **kw: sample_df)
    minio = InMemoryMinIO()

    # Normal incremental run advances watermark
    res_inc = _process_table(
        spec=spec,
        schema="olist",
        run_id="00000000-0000-0000-0000-000000000002",
        engine=MagicMock(),
        minio_client=minio,  # type: ignore[arg-type]
        metadata_store=meta,
        lookback_days=7,
        max_retries=1,
        retry_delay_seconds=0.0,
        backfill_start=None,
        backfill_end=None,
        max_ts=None,
    )
    assert res_inc.status == "SUCCESS"
    assert res_inc.curr_watermark_ts == new_ts
    meta.upsert_watermark.assert_called_once()

    # Backfill run must NOT touch watermarks
    meta.reset_mock()
    meta.get_watermark.return_value = prev_wm
    res_bf = _process_table(
        spec=spec,
        schema="olist",
        run_id="00000000-0000-0000-0000-000000000003",
        engine=MagicMock(),
        minio_client=minio,  # type: ignore[arg-type]
        metadata_store=meta,
        lookback_days=7,
        max_retries=1,
        retry_delay_seconds=0.0,
        backfill_start=datetime(2018, 1, 1, tzinfo=timezone.utc),
        backfill_end=datetime(2018, 1, 5, tzinfo=timezone.utc),
        max_ts=None,
    )
    assert res_bf.status == "SUCCESS"
    assert res_bf.execution_mode == "backfill"
    meta.upsert_watermark.assert_not_called()
