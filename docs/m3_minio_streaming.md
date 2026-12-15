# CommercePulse — M3.6 MinIO Bronze Streaming Integration

> **Module:** [bronze_sink.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/bronze_sink.py)  
> **Reused M2 Infrastructure:** [minio_client.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/pipeline/minio_client.py) (`MinIOClient`), [retry.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/pipeline/retry.py)

---

## 1. Architecture & Storage Layout

`MinIOBronzeEventHandler` implements `EventHandler` and writes micro-batches of validated Kafka events into `commercepulse-bronze` as **Snappy-compressed Parquet**:

```text
bronze/streaming/<domain>/year=YYYY/month=MM/day=DD/hour=HH/
  └─ part-p<min_p>-o<min_off>-to-p<max_p>-o<max_off>-n<count>-<sha12>.parquet
```

- **Full Envelope Preserved:** `event_id`, `event_type`, `event_version`, `event_timestamp` (UTC), `producer`, `data` (canonical JSON string), plus `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_key`, and `_ingested_at`.
- **Late-Arriving Events:** Partitioned by ingestion date/hour (`received_at` UTC) while preserving the original `event_timestamp` inside Parquet.
- **At-Least-Once & Deduplication:** Cross-system exactly-once delivery across Kafka and MinIO is **not** claimed. Instead:
  1. Offsets are committed **only** after `MinIOClient.write_parquet()` succeeds.
  2. Deterministic `(partition, offset, sha256)` object keys prevent duplicate files on exact batch replays.
  3. Within-batch duplicate `event_id`s are dropped (`keep="first"`), and downstream Silver/Gold layers deduplicate by `event_id`.
