# CommercePulse

End-to-end e-commerce data engineering platform built on the Brazilian E-Commerce Public Dataset by Olist and PostgreSQL 17.

## Project Structure

```text
CommercePulse/
├── data/
│   └── raw/olist/                  # Source Olist CSV files (kept immutable)
├── docker/
│   └── docker-compose.yml          # PostgreSQL 17 service definition
├── docs/
│   ├── dataset_exploration.md      # Initial profiling, keys, timestamps & data quality findings
│   └── database_schema.md          # Normalized PostgreSQL schema design & ER diagram
├── sql/
│   └── ddl/                        # Ordered, idempotent PostgreSQL DDL scripts
│       ├── 00_create_schema.sql
│       ├── 01_dimension_tables.sql
│       ├── 02_fact_tables.sql
│       └── 03_indexes.sql
├── src/
│   ├── config/
│   │   └── database.py             # Environment-based DB & pipeline configuration
│   └── ingestion/
│       ├── ddl_runner.py           # Executes sql/ddl/*.sql idempotently
│       ├── transformers.py         # Pandas cleaning, typing, timezone & key validation
│       ├── loader.py               # Staging-table + ON CONFLICT DO NOTHING loader
│       └── run_ingestion.py        # CLI entrypoint & ingestion summary report
├── .env.example                    # Environment variable template (no real secrets)
├── .gitignore
└── requirements.txt
```

## Prerequisites

- Python 3.11+
- Docker & Docker Compose (for local PostgreSQL 17)
- Olist CSV files placed in `data/raw/olist/`

## Setup

1. **Install Python dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Start PostgreSQL via Docker Compose (if not already running):**
   ```bash
   docker compose -f docker/docker-compose.yml up -d
   ```

3. **Configure environment variables:**
   Copy `.env.example` to `.env` and fill in your PostgreSQL credentials (never commit `.env`):
   ```bash
   cp .env.example .env
   ```
   Required variables:
   - `POSTGRES_HOST` (e.g. `localhost`)
   - `POSTGRES_PORT` (default `5432`)
   - `POSTGRES_DB` (e.g. `commercepulse`)
   - `POSTGRES_USER`
   - `POSTGRES_PASSWORD`

   Optional variables:
   - `POSTGRES_SCHEMA` (default `olist`)
   - `DATA_DIR` (default `data/raw/olist`)
   - `DDL_DIR` (default `sql/ddl`)
   - `INGESTION_CHUNK_SIZE` (default `10000`)
   - `LOG_LEVEL` (default `INFO`)

## Running the Ingestion Pipeline

Run the full historical load (creates schema/tables/indexes idempotently, cleans and loads all 9 Olist datasets in foreign-key dependency order, and prints a summary table):

```bash
python -m src.ingestion.run_ingestion
```

Optional flags:
- `--env-file path/to/.env` — load environment variables from a custom `.env` file.
- `--skip-ddl` — skip executing `sql/ddl/*.sql` before loading rows.

## Pipeline Behavior

- **Idempotent & Repeatable:** Loads chunks through temporary staging tables using `INSERT ... ON CONFLICT (<pk>) DO NOTHING`, so re-running the pipeline skips existing primary keys without creating duplicates.
- **Data Quality & Type Handling:**
  - Left-pads integer postal code prefixes (`zip_code_prefix`) to 5-character strings (`CHAR(5)`).
  - Deduplicates/aggregates `olist_geolocation_dataset.csv` to one centroid per `zip_code_prefix` (preferring in-Brazil coordinates when available).
  - Seeds untranslated product categories (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) into `olist.product_categories` with `NULL` English names to preserve strict foreign-key integrity.
  - Parses Brazil local timestamps (`America/Sao_Paulo`, handling DST transitions) into UTC `TIMESTAMPTZ` and `order_estimated_delivery_date` into `DATE`.
  - Normalizes blank/whitespace-only comments and optional product attributes to SQL `NULL`.
- **Error Isolation:** If a batch encounters a database constraint violation, it rolls back to a savepoint and retries row-by-row so valid records still commit and failed rows are logged and counted in the summary.

## M2: Incremental Batch Pipeline (PostgreSQL → MinIO Bronze)

M2 incrementally extracts Olist data from PostgreSQL into Snappy-compressed, date-partitioned Parquet files in MinIO (`commercepulse-bronze`), tracking per-table watermarks and run audit logs in `pipeline_meta.*`.

- **Architecture & Details:** See [docs/m2_batch_pipeline.md](docs/m2_batch_pipeline.md).
- **Run incremental batch pipeline:**
  ```bash
  python -m src.pipeline.run_batch
  ```
- **Run backfill for a historical date range (does not alter watermarks):**
  ```bash
  python -m src.pipeline.run_batch --backfill-start 2018-01-01 --backfill-end 2018-01-07
  ```
- **Run automated tests:**
  ```bash
  python -m pytest -v
  ```

## M3: Real-Time Streaming Pipeline (Simulator → Kafka → MinIO Bronze + DLQ)

M3 adds a real-time event streaming pipeline on top of Apache Kafka 3.9.0 (KRaft mode) and MinIO (`commercepulse-bronze`), while keeping M1 and M2 intact.

- **Architecture & Details:** [docs/m3_architecture.md](docs/m3_architecture.md) (see also `docs/m3_kafka_infrastructure.md`, `docs/m3_event_design.md`, `docs/m3_event_simulator.md`, `docs/m3_kafka_producer.md`, `docs/m3_kafka_consumer.md`, `docs/m3_minio_streaming.md`, `docs/m3_dead_letter_queue.md`, `docs/m3_end_to_end.md`).
- **1. Start Infrastructure (PostgreSQL, MinIO, Kafka KRaft):**
  ```bash
  docker compose -f docker/docker-compose.yml up -d --wait
  ```
- **2. Create Kafka Topics Idempotently:**
  ```bash
  python -m src.streaming.topics
  ```
- **3. Start the Streaming Consumer Pipeline (Kafka → MinIO Bronze Parquet + DLQ):**
  ```bash
  python -m src.streaming.run_streaming_pipeline --ensure-topics
  ```
- **4. Start the Event Simulator + Kafka Producer (in a separate terminal):**
  ```bash
  python -m src.streaming.run_producer --duration 15 --rate 20 --seed 42 --no-console
  ```
- **Inspect Kafka Topics & DLQ Messages:**
  ```bash
  docker exec commercepulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe
  docker exec commercepulse-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic commerce.dlq --from-beginning --max-messages 10
  ```
- **Inspect MinIO Bronze Streaming Data:**
  Browse `http://localhost:9101` (MinIO Console) under `commercepulse-bronze/bronze/streaming/<domain>/year=YYYY/month=MM/day=DD/hour=HH/` or use `MinIOClient.list_keys("bronze/streaming/")`.
- **Known Limitations & Future Improvements:**
  - Delivery across Kafka and MinIO is **at-least-once**; downstream Silver/Gold layers (planned for later milestones) will perform cross-batch `event_id` deduplication and schema flattening.
  - Local development runs a single-broker KRaft cluster (`replication_factor=1`); production deployment should increase broker count and replication factor to `3`.

## M4: PySpark & Silver Delta Lakehouse (Local MinIO + GCP Dataproc Ready)

M4 transforms raw historical and streaming Bronze Parquet into ACID-compliant Delta Lake Silver tables with automated data quality checks, quarantine, incremental file tracking, and a GCP Dataproc Serverless deployment architecture.

- **Architecture & Details:** [docs/m4_architecture.md](docs/m4_architecture.md) (see also `docs/m4_spark_infrastructure.md`, `docs/m4_bronze_ingestion.md`, `docs/m4_silver_transformations.md`, `docs/m4_delta_lake.md`, `docs/m4_data_quality.md`, `docs/m4_incremental_processing.md`, `docs/m4_silver_data_model.md`, `docs/m4_gcp_deployment.md`).
- **1. Start Stack (PostgreSQL, MinIO, Kafka, Spark 3.5.4 + Delta Lake 3.3.0):**
  ```bash
  docker compose -f docker/docker-compose.yml up -d --build --wait
  ```
- **2. Run Incremental Bronze → Silver Delta Pipeline:**
  ```bash
  docker exec commercepulse-spark /opt/spark/bin/spark-submit /opt/commercepulse/src/spark/run_silver_pipeline.py --mode incremental
  ```
- **3. Run Controlled Backfill:**
  ```bash
  docker exec commercepulse-spark /opt/spark/bin/spark-submit /opt/commercepulse/src/spark/run_silver_pipeline.py --mode backfill --partition 2018-01
  ```
- **4. GCP Deployment (Terraform + Dataproc Serverless Runtime 2.2):**
  See `infra/gcp/terraform/`, `scripts/gcp_submit_silver.sh`, and `docs/m4_gcp_deployment.md` (`STORAGE_BACKEND=gcp`, `GCS_BRONZE_BUCKET`, `GCS_SILVER_BUCKET`).
- **5. Run Complete Test Suite:**
  ```powershell
  $env:NO_PROXY="localhost,127.0.0.1"; python -m pytest -v
  ```
