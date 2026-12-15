# CommercePulse M4.5 — Data Quality Framework

## 1. Overview

The M4.5 Data Quality Framework (`src/spark/quality/`) evaluates Silver DataFrames before persistence, separates valid records from failing records, and quarantines invalid records to Delta Lake with full diagnostic metadata rather than silently dropping them.

## 2. Rule Categories (`src/spark/quality/rules.py`)

Each dataset has a configurable `DatasetQualityConfig` in `DEFAULT_BATCH_QUALITY_RULES` (all 9 Olist tables) or `DEFAULT_STREAMING_QUALITY_RULES` (all 4 streaming domains):

1. **Schema checks**: `required_columns`, `expected_types`, and optional `allow_extra_columns`.
2. **Completeness**: `not_null_columns` enforced at the row level while keeping legitimate nullable columns (e.g. `review_comment_message`, `order_delivered_customer_date`) nullable.
3. **Uniqueness**: Primary-key uniqueness on historical tables and `event_id` uniqueness on streaming tables.
4. **Validity**: Configurable SQL predicates (`ValidityRule`), including allowed `order_status` values, positive `price`, non-negative `freight_value` and `payment_value`, `review_score BETWEEN 1 AND 5`, valid latitude/longitude bounds, and non-null `event_timestamp`.
5. **Referential integrity**: `ForeignKeyRule` checks (`orders -> customers`, `order_items -> orders/products/sellers`, `order_payments -> orders`).

## 3. Severity & Quarantine (`src/spark/quality/engine.py`)

- **`error` severity**: Quarantines failing rows and marks `QualityReport.passed = False`.
- **`warning` severity**: Recorded in `QualityReport.checks` and `warning_records` without blocking valid rows (e.g., `has_lifecycle_inversion`, `is_within_brazil_bbox`).
- **Quarantine Delta Table**: Written to `<silver_base>/quarantine/<dataset_name>` with `_dq_failure_reason`, `_dq_failed_rules`, `_dq_run_id`, `_dq_dataset_name`, and `_dq_quarantined_at`.
- **Quality Reports**: `QualityReport.to_dict()` / `write_json(...)` exports per-run check results and counts.

## 4. Verification

Verified via `tests/test_m4_data_quality.py` (`src/spark/run_quality_m45_validation.py`):
- Clean historical and streaming Silver data passes without quarantine.
- Injected invalid `order_status`, orphan `customer_id`, and duplicate `order_id` rows are quarantined (`4` of `23` rows) into Delta Lake with failure reasons while valid rows (`19`) proceed cleanly.
- Missing required columns fail the schema check cleanly.
