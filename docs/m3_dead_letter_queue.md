# CommercePulse — M3.7 Dead Letter Queue (DLQ) & Failure Handling

> **Module:** [dlq.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/dlq.py)  
> **DLQ Topic:** `commerce.dlq` (1 partition, 7-day retention, keyed by `original_event_id`)

---

## 1. Failure Classification & Retry Policy

`ResilientDLQHandler` wraps `MinIOBronzeEventHandler` (or any `EventHandler`):
- **Permanent Validation Errors (`MALFORMED_JSON`, `SCHEMA_VALIDATION`):** Immediately routed to `commerce.dlq` without retrying.
- **Transient Sink/Network Errors (`TRANSIENT_EXHAUSTED`):** `ConnectionError`, `TimeoutError`, `BotoCoreError`, `ClientError`, `OperationalError`, `KafkaException` are retried up to `max_retries` with exponential backoff (`retry_delay * 2^(attempt-1)`). If retries exhaust, the records are routed to `commerce.dlq`.
- **Permanent Processing Errors (`PROCESSING_ERROR`):** Non-transient exceptions route immediately to `commerce.dlq`.
- **Confirmed Commit Rule:** Kafka offsets are committed **only** after records are persisted to MinIO Bronze (`succeeded`) **or** synchronously confirmed in `commerce.dlq` (`dlq_routed`). If `DLQPublisher.publish_dlq()` fails, the offset is **not** committed.

---

## 2. Inspecting & Replaying DLQ Messages

```bash
# Inspect DLQ messages from the console
docker exec commercepulse-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic commerce.dlq \
  --from-beginning --max-messages 10
```

Or in Python via `read_dlq_messages("localhost:9092")`:
1. Inspect `error_category`, `failure_reason`, `source_topic`, and `original_payload`.
2. Fix the producer bug or patch `original_payload`, then re-validate with `validate_event()` and re-publish to `source_topic` via `CommerceKafkaProducer.publish_event()`.
