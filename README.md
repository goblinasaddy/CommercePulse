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
  pytest -v
  ```
