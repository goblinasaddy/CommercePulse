"""PostgreSQL persistence for pipeline watermarks and execution audit metadata."""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.pipeline.retry import execute_with_retry
from src.pipeline.watermark import WatermarkState

logger = logging.getLogger(__name__)


class MetadataStore:
    """Manages `pipeline_meta.watermarks` and `pipeline_meta.pipeline_runs`."""

    def __init__(
        self,
        engine: Engine,
        ddl_path: Path,
        *,
        max_retries: int = 3,
        retry_delay_seconds: float = 2.0,
    ) -> None:
        self.engine = engine
        self.ddl_path = ddl_path
        self.max_retries = max_retries
        self.retry_delay_seconds = retry_delay_seconds

    def ensure_metadata_tables(self) -> None:
        if not self.ddl_path.exists():
            raise FileNotFoundError(f"Metadata DDL file not found: {self.ddl_path}")
        sql_text = self.ddl_path.read_text(encoding="utf-8").strip()

        def _apply() -> None:
            with self.engine.begin() as conn:
                raw_cur = conn.connection.cursor()
                raw_cur.execute(sql_text)

        execute_with_retry(
            _apply,
            operation_name="ensure_metadata_tables",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def get_watermark(self, table_name: str) -> WatermarkState | None:
        def _query() -> WatermarkState | None:
            with self.engine.connect() as conn:
                row = conn.execute(
                    text(
                        """
                        SELECT table_name, extraction_strategy, watermark_ts, watermark_id
                        FROM pipeline_meta.watermarks
                        WHERE table_name = :table_name
                        """
                    ),
                    {"table_name": table_name},
                ).fetchone()
            if row is None:
                return None
            return WatermarkState(
                table_name=row[0],
                extraction_strategy=row[1],
                watermark_ts=row[2],
                watermark_id=row[3],
            )

        return execute_with_retry(
            _query,
            operation_name=f"get_watermark({table_name})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def start_run(
        self,
        *,
        run_id: str,
        source_table: str,
        execution_mode: str,
        started_at: datetime,
        prev_watermark: WatermarkState | None,
        backfill_start: datetime | None = None,
        backfill_end: datetime | None = None,
    ) -> None:
        def _insert() -> None:
            with self.engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        INSERT INTO pipeline_meta.pipeline_runs (
                            run_id, source_table, execution_mode, started_at,
                            status, prev_watermark_ts, prev_watermark_id,
                            backfill_start, backfill_end
                        )
                        VALUES (
                            CAST(:run_id AS UUID), :source_table, :execution_mode, :started_at,
                            'RUNNING', :prev_wm_ts, :prev_wm_id,
                            :backfill_start, :backfill_end
                        )
                        """
                    ),
                    {
                        "run_id": run_id,
                        "source_table": source_table,
                        "execution_mode": execution_mode,
                        "started_at": started_at,
                        "prev_wm_ts": prev_watermark.watermark_ts if prev_watermark else None,
                        "prev_wm_id": prev_watermark.watermark_id if prev_watermark else None,
                        "backfill_start": backfill_start,
                        "backfill_end": backfill_end,
                    },
                )

        execute_with_retry(
            _insert,
            operation_name=f"start_run({source_table})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def complete_run(
        self,
        *,
        run_id: str,
        source_table: str,
        completed_at: datetime,
        records_extracted: int,
        records_written: int,
        records_rejected: int,
        curr_watermark_ts: datetime | None,
        curr_watermark_id: str | None,
    ) -> None:
        def _update() -> None:
            with self.engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        UPDATE pipeline_meta.pipeline_runs
                        SET completed_at = :completed_at,
                            records_extracted = :records_extracted,
                            records_written = :records_written,
                            records_rejected = :records_rejected,
                            status = 'SUCCESS',
                            curr_watermark_ts = :curr_wm_ts,
                            curr_watermark_id = :curr_wm_id
                        WHERE run_id = CAST(:run_id AS UUID)
                          AND source_table = :source_table
                        """
                    ),
                    {
                        "run_id": run_id,
                        "source_table": source_table,
                        "completed_at": completed_at,
                        "records_extracted": records_extracted,
                        "records_written": records_written,
                        "records_rejected": records_rejected,
                        "curr_wm_ts": curr_watermark_ts,
                        "curr_wm_id": curr_watermark_id,
                    },
                )

        execute_with_retry(
            _update,
            operation_name=f"complete_run({source_table})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def fail_run(
        self,
        *,
        run_id: str,
        source_table: str,
        completed_at: datetime,
        error_message: str,
        records_extracted: int = 0,
        records_written: int = 0,
        records_rejected: int = 0,
    ) -> None:
        def _update() -> None:
            with self.engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        UPDATE pipeline_meta.pipeline_runs
                        SET completed_at = :completed_at,
                            records_extracted = :records_extracted,
                            records_written = :records_written,
                            records_rejected = :records_rejected,
                            status = 'FAILED',
                            error_message = :error_message
                        WHERE run_id = CAST(:run_id AS UUID)
                          AND source_table = :source_table
                        """
                    ),
                    {
                        "run_id": run_id,
                        "source_table": source_table,
                        "completed_at": completed_at,
                        "records_extracted": records_extracted,
                        "records_written": records_written,
                        "records_rejected": records_rejected,
                        "error_message": error_message[:2000],
                    },
                )

        execute_with_retry(
            _update,
            operation_name=f"fail_run({source_table})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def upsert_watermark(
        self,
        *,
        table_name: str,
        extraction_strategy: str,
        watermark_ts: datetime | None,
        watermark_id: str | None,
        run_id: str,
    ) -> None:
        """Advance watermark state only after successful extraction and Bronze write."""
        def _upsert() -> None:
            with self.engine.begin() as conn:
                conn.execute(
                    text(
                        """
                        INSERT INTO pipeline_meta.watermarks (
                            table_name, extraction_strategy, watermark_ts, watermark_id,
                            last_run_id, updated_at
                        )
                        VALUES (
                            :table_name, :extraction_strategy, :watermark_ts, :watermark_id,
                            CAST(:run_id AS UUID), NOW()
                        )
                        ON CONFLICT (table_name) DO UPDATE SET
                            extraction_strategy = EXCLUDED.extraction_strategy,
                            watermark_ts = EXCLUDED.watermark_ts,
                            watermark_id = EXCLUDED.watermark_id,
                            last_run_id = EXCLUDED.last_run_id,
                            updated_at = NOW()
                        """
                    ),
                    {
                        "table_name": table_name,
                        "extraction_strategy": extraction_strategy,
                        "watermark_ts": watermark_ts,
                        "watermark_id": watermark_id,
                        "run_id": run_id,
                    },
                )

        execute_with_retry(
            _upsert,
            operation_name=f"upsert_watermark({table_name})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )
