# CommercePulse M4 — Silver Delta Lakehouse Architecture

## 1. End-to-End Bronze-to-Silver Data Flow

```
PostgreSQL (Olist Historical) ──▶ M2 Batch Ingestion ──┐
                                                      ├──▶ Bronze Parquet (MinIO s3a:// / GCS gs://)
Event Simulator ──▶ M3 Kafka ──▶ M3 Streaming ────────┘            │
                                                                   ▼
                                                      M4 PySpark + Delta Lake 3.3.0
                                                      ├── BronzeReader (explicit schemas)
                                                      ├── Silver Batch & Streaming Transforms
                                                      ├── DataQualityEngine + Quarantine
                                                      ├── IncrementalSilverProcessor (Delta MERGE)
                                                      └── Integrated Silver Models
                                                                   │
                                                                   ▼
                                                      Silver Delta Lakehouse
                                                      ├── silver/<9 historical tables>
                                                      ├── silver/streaming/<4 domains>
                                                      ├── silver/integrated/<orders_enriched, order_items_enriched, unified_streaming_events>
                                                      ├── silver/quarantine/<dataset>
                                                      └── silver/_metadata/<processed_files, pipeline_runs>
```

## 2. Component Responsibilities

| Module | Responsibility |
|---|---|
| `src/spark/config.py` & `session.py` | Environment-driven Spark + Delta Lake 3.3.0 session (`STORAGE_BACKEND=local|gcp`) |
| `src/spark/bronze_reader.py` & `bronze_schemas.py` | Explicit-schema Parquet ingestion, nanosecond timestamp & NullType normalization |
| `src/spark/silver/batch_transforms.py` | Cleaning, type normalization, and PK deduplication for all 9 Olist tables |
| `src/spark/silver/streaming_transforms.py` | Event payload parsing, `event_id` deduplication, and `ingestion_delay_seconds` for 4 Kafka domains |
| `src/spark/delta_io.py` | ACID Delta Lake writes, `MERGE` upserts, time travel, history, schema enforcement/evolution, overwrite protection |
| `src/spark/quality/` | Schema, completeness, uniqueness, validity, and FK checks with Delta quarantine & JSON reports |
| `src/spark/silver/incremental.py` | File-level tracking (`_metadata/processed_files`), run auditing (`_metadata/pipeline_runs`), idempotent MERGE & backfills |
| `src/spark/silver/modeling.py` | Fan-out-free integrated Silver tables and relationship audits; strict `olist_batch` vs `kafka_streaming` separation |
| `src/spark/run_silver_pipeline.py` | Unified runner for local MinIO and GCP Dataproc Serverless |

## 3. Local Execution

```bash
docker compose -f docker/docker-compose.yml up -d --build --wait
docker exec commercepulse-spark /opt/spark/bin/spark-submit /opt/commercepulse/src/spark/run_silver_pipeline.py --mode incremental
```

## 4. Live M4.9 Audit Metrics (Local MinIO)

Captured in `docs/m49_run_metrics.json` (`duration_seconds: 109.66`):
- **Historical Batch**: `customers` (99,441), `orders` (99,441), `order_items` (112,650), `order_payments` (103,886), `order_reviews` (99,224), `products` (32,951), `sellers` (3,095), `geolocation` (19,015), `product_categories` (71 written / 2 quarantined for null English translation).
- **Streaming**: `orders` (212 raw → 23 unique `event_id`), `payments` (106 → 14), `inventory` (86 → 12), `customer_events` (528 → 51).
- **Integrated Silver**: `orders_enriched` (99,441), `order_items_enriched` (112,650), `unified_streaming_events` (100).
- **Referential Integrity**: 0 unmatched rows across `orders->customers`, `order_items->orders/products/sellers`, `order_payments->orders`, `order_reviews->orders`; 13 unmatched `products->product_categories` (where `category_name` is missing in Olist's translation CSV).

## 5. GCP Deployment & Known Limitations

- **GCP Architecture**: Terraform (`infra/gcp/terraform/`) + Dataproc Serverless Runtime 2.2 (`scripts/gcp_submit_silver.sh`) documented in `docs/m4_gcp_deployment.md`. Not executed in cloud locally because `gcloud` CLI is not installed on this workstation.
- **Known Limitations**:
  - `geolocation` has multiple coordinates per `zip_code_prefix` in Olist; Silver deduplicates to one canonical row per `zip_code_prefix`.
  - Streaming Bronze files contained replayed Kafka messages; `event_id` deduplication in Silver reduces 932 raw rows to 100 unique events.
