# CommercePulse M4.6 — Incremental Silver Processing

## 1. Architecture

`IncrementalSilverProcessor` (`src/spark/silver/incremental.py`) tracks processed Bronze Parquet files and pipeline execution metadata in Delta Lake tables under `<silver_base>/_metadata/`:

- **`_metadata/processed_files`**: `(dataset_name, file_path, file_size, modification_time, run_id, processed_at)`
- **`_metadata/pipeline_runs`**: `(run_id, dataset_name, mode, source_files_count, started_at, completed_at, records_read, records_written, records_rejected, status, error_message)`

## 2. Execution Modes

- **Incremental (`mode="incremental"`)**: Discovers `.parquet` files in Bronze via Hadoop FS, filters out files already recorded in `_metadata/processed_files`, transforms and DQ-evaluates only new files, and merges valid rows into the target Silver Delta table using `DeltaStorageClient.merge(...)`. If no new files exist, records `NO_OP` without modifying Silver data.
- **Backfill (`mode="backfill"`)**: Reprocesses matching partitions (`partition_substring`) using idempotent Delta `MERGE` on primary keys (`BATCH_MERGE_KEYS`) or `event_id` (`STREAMING_MERGE_KEYS`) without corrupting incremental state for other partitions.

## 3. Failure Recovery

`_metadata/processed_files` is updated **only after** the Silver Delta `MERGE` commits. If an error occurs prior to commit, `_metadata/pipeline_runs` logs `status="FAILED"` with the error message and the pending files remain unprocessed for the next retry.

## 4. Verification

Verified via `tests/test_m4_incremental.py` (`src/spark/run_incremental_m46_validation.py`):
- Simulated pre-commit failure logs `FAILED` and leaves `_metadata/processed_files` untouched.
- Recovery run processes pending files and writes Silver Delta records.
- Subsequent incremental run returns `NO_OP` with zero duplicates.
- Controlled `backfill` re-merges without changing row counts.
- Streaming `orders` domain processes incrementally and deduplicates via `event_id`.
