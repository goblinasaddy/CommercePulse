"""Pure watermark and extraction-window calculation utilities."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pandas as pd


@dataclass(frozen=True)
class WatermarkState:
    """Persisted extraction watermark for a single source table."""

    table_name: str
    extraction_strategy: str
    watermark_ts: datetime | None
    watermark_id: str | None


@dataclass(frozen=True)
class ExtractionWindow:
    """Computed lower/upper bounds for an incremental or backfill extraction."""

    window_start_ts: datetime | None
    window_start_id: str | None
    window_end_ts: datetime | None
    is_backfill: bool
    use_tie_breaker: bool


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_extraction_window(
    prev_watermark: WatermarkState | None,
    *,
    lookback_days: int = 7,
    backfill_start: datetime | None = None,
    backfill_end: datetime | None = None,
    max_ts: datetime | None = None,
) -> ExtractionWindow:
    """Compute extraction bounds from previous watermark, lookback window, or backfill range."""
    if backfill_start is not None or backfill_end is not None:
        if backfill_start is None or backfill_end is None:
            raise ValueError("Both backfill_start and backfill_end must be provided for backfill.")
        start_utc = _ensure_utc(backfill_start)
        end_utc = _ensure_utc(backfill_end)
        assert start_utc is not None and end_utc is not None
        if start_utc > end_utc:
            raise ValueError("backfill_start must be <= backfill_end.")
        return ExtractionWindow(
            window_start_ts=start_utc,
            window_start_id=None,
            window_end_ts=end_utc,
            is_backfill=True,
            use_tie_breaker=False,
        )

    end_utc = _ensure_utc(max_ts)
    if prev_watermark is None or prev_watermark.watermark_ts is None:
        return ExtractionWindow(
            window_start_ts=None,
            window_start_id=None,
            window_end_ts=end_utc,
            is_backfill=False,
            use_tie_breaker=False,
        )

    prev_ts_utc = _ensure_utc(prev_watermark.watermark_ts)
    assert prev_ts_utc is not None

    if lookback_days > 0:
        effective_start = prev_ts_utc - timedelta(days=lookback_days)
        return ExtractionWindow(
            window_start_ts=effective_start,
            window_start_id=None,
            window_end_ts=end_utc,
            is_backfill=False,
            use_tie_breaker=False,
        )

    return ExtractionWindow(
        window_start_ts=prev_ts_utc,
        window_start_id=prev_watermark.watermark_id,
        window_end_ts=end_utc,
        is_backfill=False,
        use_tie_breaker=True,
    )


def compute_next_watermark(
    df: pd.DataFrame,
    *,
    ts_col: str,
    id_col: str,
    prev_watermark: WatermarkState | None,
) -> tuple[datetime | None, str | None]:
    """Compute the new (max_ts, max_id_at_max_ts) watermark without ever regressing."""
    prev_ts = _ensure_utc(prev_watermark.watermark_ts) if prev_watermark else None
    prev_id = prev_watermark.watermark_id if prev_watermark else None

    if df.empty:
        return prev_ts, prev_id

    ts_series = pd.to_datetime(df[ts_col], utc=True)
    max_ts_pd = ts_series.max()
    if pd.isna(max_ts_pd):
        return prev_ts, prev_id

    max_ts = max_ts_pd.to_pydatetime()
    max_id = str(df.loc[ts_series == max_ts_pd, id_col].astype(str).max())

    if prev_ts is None or max_ts > prev_ts:
        return max_ts, max_id
    if max_ts == prev_ts:
        if prev_id is None or max_id > prev_id:
            return max_ts, max_id
    return prev_ts, prev_id
