# CommercePulse — M2 Incremental Batch Data Pipeline

> **Architecture:** PostgreSQL (`olist`) → Python Extraction & Validation → MinIO Bronze Layer (Partitioned Parquet)  
> **Metadata & State:** PostgreSQL (`pipeline_meta.watermarks`, `pipeline_meta.pipeline_runs`)

---

## 1. Architecture Overview

```text
PostgreSQL (olist.*) ──[SQLAlchemy Parameterized Watermark / Full-Load]──▶ Python Extractor
                                                                                │
                                                                                ▼
                                                                      Data Validator (PK & Bounds)
                                                                       ├── Valid ──▶ Bronze Parquet Writer (MinIO)
                                                                       │             └─ bronze/olist/<table>/...
                                                                       └── Invalid ─▶ Quarantine Parquet (MinIO)
                                                                                     └─ quarantine/olist/<table>/...
```

### Infrastructure (`docker/docker-compose.yml`)
- **PostgreSQL 17** (`commercepulse-postgres`, port `5432`) — holds `olist` source tables and `pipeline_meta` state/audit tables.
- **MinIO** (`commercepulse-minio` via `cgr.dev/chainguard/minio:latest`, ports `9000` API / `9001` Console) — S3-compatible Bronze Data Lake backed by persistent Docker volume `minio_data`.
  *(Note: Chainguard's MinIO image is used because `minio/minio` community tags were removed from Docker Hub.)*

---

## 2. Extraction Strategy by Table

Because the Olist dataset is historical and lacks `updated_at` modification columns, extraction strategies are assigned truthfully per table:

| Table | Strategy | Incremental / Partition Key | Rationale |
| --- | --- | --- | --- |
| `product_categories` | `full_load` | `ingestion_date=YYYY-MM-DD` | Small static lookup (73 rows), no timestamp column. |
| `geolocation` | `full_load` | `ingestion_date=YYYY-MM-DD` | Deduplicated zip reference (19,015 rows), no timestamp column. |
| `customers` | `full_load` | `ingestion_date=YYYY-MM-DD` | Dimension snapshot (99,441 rows), no timestamp column. |
| `sellers` | `full_load` | `ingestion_date=YYYY-MM-DD` | Dimension table (3,095 rows), no timestamp column. |
| `products` | `full_load` | `ingestion_date=YYYY-MM-DD` | Catalog dimension (32,951 rows), no timestamp column. |
| `orders` | `incremental` | `(order_purchase_timestamp, order_id)` | `order_purchase_timestamp` is `NOT NULL`; `order_id` breaks identical-timestamp ties. |
| `order_items` | `incremental` | Joined to `orders` via `order_id` (`o.order_purchase_timestamp, o.order_id`) | Ensures line items match parent order windows; avoids 2020 `shipping_limit_date` outliers. |
| `order_payments` | `incremental` | Joined to `orders` via `order_id` (`o.order_purchase_timestamp, o.order_id`) | `order_payments` has no timestamp column of its own. |
| `order_reviews` | `incremental` | Joined to `orders` via `order_id` (`o.order_purchase_timestamp, o.order_id`) | Keeps reviews aligned with their parent order partitions. |

---

## 3. Watermark, Lookback, Idempotency & Backfill

- **Lookback Window (`PIPELINE_LOOKBACK_DAYS`, default `7`):** When `lookback_days > 0`, each incremental run re-extracts `[prev_watermark_ts - lookback_days, ∞)` to capture late-arriving records. When `lookback_days = 0`, extraction uses strict composite tie-breaking: `(ts > prev_ts) OR (ts = prev_ts AND id > prev_id)`.
- **Idempotent Partition Merge:** Incremental tables are partitioned by event date (`bronze/olist/<table>/year=YYYY/month=MM/day=DD/data.parquet`), and full-load dimensions by `ingestion_date=YYYY-MM-DD/data.parquet`. Before writing a partition, existing Parquet records are read, concatenated with the new batch, and deduplicated by the table's natural primary key keeping the latest `_ingested_at`. Re-runs and overlapping lookback windows produce **zero duplicate logical records**.
- **Failure Safety:** `pipeline_meta.watermarks` is updated **only** after validation, Bronze Parquet upload, and `pipeline_meta.pipeline_runs` completion succeed. Failed runs record `status='FAILED'` and leave the previous watermark intact.
- **Backfill (`--backfill-start`, `--backfill-end`):** Re-processes historical date ranges (`execution_mode='backfill'`) for incremental tables without modifying `pipeline_meta.watermarks`.

---

## 4. Running the Pipeline & Tests

```bash
# 1. Start PostgreSQL and MinIO
docker compose -f docker/docker-compose.yml up -d

# 2. Run M2 incremental batch pipeline
python -m src.pipeline.run_batch

# 3. Run incremental catch-up with custom lookback
python -m src.pipeline.run_batch --lookback-days 7

# 4. Run historical backfill (does not alter incremental watermarks)
python -m src.pipeline.run_batch --backfill-start 2018-01-01 --backfill-end 2018-01-07

# 5. Run automated pytest suite
pytest -v
```
