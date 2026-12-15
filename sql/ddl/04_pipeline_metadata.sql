-- ============================================================================
-- CommercePulse - M2 Pipeline Watermarks & Execution Metadata Tables
-- Target DBMS: PostgreSQL 17
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS pipeline_meta;

CREATE TABLE IF NOT EXISTS pipeline_meta.watermarks (
    table_name          VARCHAR(64) NOT NULL,
    extraction_strategy VARCHAR(32) NOT NULL,
    watermark_ts        TIMESTAMPTZ NULL,
    watermark_id        CHAR(32)    NULL,
    last_run_id         UUID        NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_pipeline_watermarks PRIMARY KEY (table_name),
    CONSTRAINT ck_watermarks_strategy CHECK (extraction_strategy IN ('incremental', 'full_load'))
);

CREATE TABLE IF NOT EXISTS pipeline_meta.pipeline_runs (
    run_id              UUID        NOT NULL,
    source_table        VARCHAR(64) NOT NULL,
    execution_mode      VARCHAR(16) NOT NULL,
    started_at          TIMESTAMPTZ NOT NULL,
    completed_at        TIMESTAMPTZ NULL,
    records_extracted   INTEGER     NOT NULL DEFAULT 0,
    records_written     INTEGER     NOT NULL DEFAULT 0,
    records_rejected    INTEGER     NOT NULL DEFAULT 0,
    status              VARCHAR(16) NOT NULL,
    error_message       TEXT        NULL,
    prev_watermark_ts   TIMESTAMPTZ NULL,
    prev_watermark_id   CHAR(32)    NULL,
    curr_watermark_ts   TIMESTAMPTZ NULL,
    curr_watermark_id   CHAR(32)    NULL,
    backfill_start      TIMESTAMPTZ NULL,
    backfill_end        TIMESTAMPTZ NULL,
    CONSTRAINT pk_pipeline_runs PRIMARY KEY (run_id, source_table),
    CONSTRAINT ck_pipeline_runs_mode CHECK (execution_mode IN ('incremental', 'full_load', 'backfill')),
    CONSTRAINT ck_pipeline_runs_status CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_table_started
    ON pipeline_meta.pipeline_runs (source_table, started_at DESC);
