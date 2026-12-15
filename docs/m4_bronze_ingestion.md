# CommercePulse — M4.2 PySpark Bronze Data Ingestion

> **Modules:** [bronze_schemas.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/bronze_schemas.py), [bronze_reader.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/bronze_reader.py), [inspection.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/inspection.py), [run_bronze_inspection.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/run_bronze_inspection.py)

---

## 1. Bronze Storage Layouts

1. **Historical Batch (`bronze/olist/<table>/`):**
   - Full-load dimensions (`product_categories`, `geolocation`, `customers`, `sellers`, `products`): `ingestion_date=YYYY-MM-DD/data.parquet`
   - Incremental facts (`orders`, `order_items`, `order_payments`, `order_reviews`): `year=YYYY/month=MM/day=DD/data.parquet`
   - Includes M2 metadata: `_ingested_at`, `_source_table`, `_pipeline_run_id`.
2. **Streaming Events (`bronze/streaming/<domain>/`):**
   - 4 domains (`orders`, `payments`, `inventory`, `customer_events`): `year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet`
   - Preserves full JSON `EventEnvelope` (`event_id`, `event_type`, `event_version`, `event_timestamp`, `producer`, `data`) + Kafka metadata (`_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_key`, `_ingested_at`).

---

## 2. Reader Architecture & Schema Handling

- **`BronzeReader`:** Supports reading individual tables/domains or all 9 batch tables / 4 streaming domains via `read_batch_table()`, `read_batch_tables()`, `read_streaming_domain()`, and `read_streaming_domains()`.
- **Explicit Schemas & Partition Consistency:** Passes explicit Parquet read schemas (`_build_parquet_read_schema`) with `recursiveFileLookup=true`, preventing partition-level `NullType`/`INT32` vs `STRING`/`BIGINT` merge errors (e.g., partitions where `order_approved_at` or `review_comment_title` are 100% `NULL`).
- **Nanosecond Timestamp Normalization:** [session.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/session.py) sets `spark.sql.legacy.parquet.nanosAsLong=true` and `spark.sql.parquet.enableVectorizedReader=false`, and `BronzeReader` converts PyArrow `TIMESTAMP(NANOS, tz=UTC)` columns cleanly to Spark `TimestampType` via `F.timestamp_micros((col / 1000).cast("long"))` without modifying M2/M3 pipelines.
- **Nested Streaming Payloads:** `read_streaming_domain(..., parse_payload=True)` parses the JSON `data` string into `payload_map` (`map<string, string>`) for direct Spark inspection while keeping raw `data` intact.

---

## 3. Running Bronze Inspection & Tests

```bash
# Inspect all 9 historical + 4 streaming Bronze datasets in MinIO
docker exec commercepulse-spark /opt/spark/bin/spark-submit /opt/commercepulse/src/spark/run_bronze_inspection.py

# Run complete test suite (M2 + M3 + M4.1 + M4.2)
python -m pytest -v
```

---

## 4. Known Limitations

- `spark.sql.parquet.enableVectorizedReader=false` trades a small amount of scan throughput in exchange for safely reading historical partitions that contain all-null `INT32` placeholder columns alongside `BIGINT` nanosecond timestamps.
- Streaming Bronze domains contain duplicate `event_id`s across separate test consumer-group runs; deduplication and payload flattening belong to M4.3+ Silver transformations.
