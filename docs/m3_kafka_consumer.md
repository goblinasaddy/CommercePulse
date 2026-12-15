# CommercePulse — M3.5 Kafka Consumer

> **Modules:** [config.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/config.py), [consumer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/consumer.py), [run_consumer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/run_consumer.py)

---

## 1. Design & Guarantees

- **Subscribes to all 4 domain topics:** `commerce.orders`, `commerce.payments`, `commerce.inventory`, `commerce.customer_events`.
- **Manual Offset Commits Only:** `enable.auto.commit=False` is enforced in `KafkaConsumerConfig`. Offsets (`offset + 1`) are committed synchronously **only** after `EventHandler.handle_batch()` succeeds, and partitions with unpersisted failures are excluded from commits.
- **Pluggable Processing (`EventHandler`):** Decouples Kafka polling/rebalance management from business processing (`LoggingEventHandler` in M3.5; MinIO Bronze & DLQ handlers in M3.6–M3.7).
- **Observability (`ConsumerMetrics`):** Tracks `consumed`, `processed`, `failed`, `broker_errors`, `commits`, `events_by_topic`, `avg_latency_ms`, `max_latency_ms`, and per-partition `lag_by_partition`.

---

## 2. Running the M3.5 Consumer

```bash
python -m src.streaming.run_consumer --group-id commercepulse-dev --duration 5
```
