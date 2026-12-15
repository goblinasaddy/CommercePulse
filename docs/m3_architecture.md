# CommercePulse — M3 Real-Time Streaming Architecture

> **Status:** Complete (M3.1–M3.9)  
> **Stack:** Apache Kafka 3.9.0 (KRaft) · `confluent-kafka` · Pydantic v2 · MinIO (`commercepulse-bronze`) · Snappy Parquet

---

## 1. End-to-End Architecture

```text
EcommerceEventSimulator (M3.3, Kafka-independent)
   │  (on_event callback + optional JSONL/console)
   ▼
CommerceKafkaProducer (M3.4)
   │  acks=all · idempotence=true · snappy · M3.2 validate_event()
   ▼
Apache Kafka 3.9.0 KRaft (M3.1–M3.2)
   ├── commerce.orders          (3p, key=order_id)
   ├── commerce.payments        (3p, key=order_id)
   ├── commerce.inventory       (3p, key=product_id)
   ├── commerce.customer_events (3p, key=customer_id)
   └── commerce.dlq             (1p, key=original event_id)
   ▼
CommerceKafkaConsumer (M3.5)
   │  enable.auto.commit=False · validate_event_safe()
   ▼
ResilientDLQHandler (M3.7)
   ├── Valid ──▶ MinIOBronzeEventHandler (M3.6) ──▶ MinIO Snappy Parquet
   │                (bronze/streaming/<domain>/year=YYYY/month=MM/day=DD/hour=HH/...)
   ├── Transient Failure (retried w/ exponential backoff) ──▶ commerce.dlq if exhausted
   └── Permanent / Malformed Failure ──▶ DLQPublisher (confirmed) ──▶ commerce.dlq
   ▼
Manual Synchronous Offset Commit (only after confirmed Bronze write or DLQ publish)
```

---

## 2. Component Responsibilities

| Component | Module | Responsibility |
| --- | --- | --- |
| Topic Definitions | [topics.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/topics.py) | Idempotent creation of the 5 Kafka topics (7-day retention, `delete` cleanup). |
| Event Schemas | [schemas.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/schemas.py) | Common `EventEnvelope` (`UUID`, UTC timestamp, explicit version) + 14 Olist-aligned domain models with fixed-point `Decimal` money. |
| Event Validator | [validator.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/validator.py) | Strict validation (`validate_event`) and DLQ-safe validation (`validate_event_safe`), topic & partition key routing. |
| Simulator | [engine.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/simulator/engine.py) | Standalone stateful order/payment/inventory/customer simulator with fixed-seed reproducibility and rate control. |
| Kafka Producer | [producer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/producer.py) | Reliable `confluent-kafka` producer with delivery callbacks, `BufferError` polling, flush, and latency/topic metrics. |
| Kafka Consumer | [consumer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/consumer.py) | Manual-commit consumer with rebalance hooks, lag estimation, and pluggable `EventHandler`. |
| MinIO Bronze Sink | [bronze_sink.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/bronze_sink.py) | Micro-batch Snappy Parquet writer reusing M2 `MinIOClient` with deterministic `(partition, offset, sha256)` keys. |
| DLQ & Retries | [dlq.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/dlq.py) | Transient vs. permanent classification, exponential backoff retries, confirmed DLQ publication, and `read_dlq_messages` inspector. |
| Pipeline Runner | [run_streaming_pipeline.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/run_streaming_pipeline.py) | Single CLI entrypoint wiring consumer, Bronze sink, DLQ handler, and consolidated metrics. |

---

## 3. Reliability & Delivery Guarantees

- **At-Least-Once Across Kafka & MinIO:** Cross-system exactly-once delivery is not claimed. Offsets are committed synchronously only after `MinIOBronzeEventHandler` succeeds or `DLQPublisher` confirms delivery to `commerce.dlq`.
- **Replay & Duplicate Safety:** Within-batch `event_id` deduplication + deterministic `(partition, offset, sha256)` object keys prevent duplicate files on exact replays; downstream Silver/Gold layers deduplicate on `event_id`.
- **Observability:** `ProducerMetrics`, `ConsumerMetrics` (including per-partition lag), `BronzeSinkMetrics` (writes OK/Err, flush durations), and `DLQMetrics` (DLQ sent, retries) are logged and printed on shutdown.
