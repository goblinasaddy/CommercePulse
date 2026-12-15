# CommercePulse — M3.4 Kafka Event Producer

> **Modules:** [config.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/config.py), [producer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/producer.py), [run_producer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/run_producer.py)  
> **Client Library:** `confluent-kafka` (`Producer`)

---

## 1. Architecture & Separation of Concerns

`EcommerceEventSimulator` (`src/simulator/`) remains 100% Kafka-independent. Integration is achieved via its `on_event` callback hook:

```text
EcommerceEventSimulator (M3.3)
   ├── Optional JSONL file + Console output (standalone mode preserved)
   └── on_event ──▶ CommerceKafkaProducer (M3.4)
                       ├── validate_event() (M3.2)
                       ├── Route topic & partition key (order_id / product_id / customer_id)
                       ├── confluent_kafka.Producer (acks=all, idempotence, retries, snappy)
                       └── Delivery callbacks ──▶ ProducerMetrics (attempted, delivered, failed, latency)
```

---

## 2. Environment Configuration (`.env`)

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker bootstrap address. |
| `KAFKA_CLIENT_ID` | `commercepulse-event-producer` | Producer client identifier. |
| `KAFKA_PRODUCER_ACKS` | `all` | Wait for full ISR acknowledgment. |
| `KAFKA_PRODUCER_ENABLE_IDEMPOTENCE` | `true` | Prevents duplicate writes on broker retries. |
| `KAFKA_PRODUCER_RETRIES` | `5` | Automatic retry attempts on transient errors. |
| `KAFKA_PRODUCER_RETRY_BACKOFF_MS` | `200` | Backoff between retries. |
| `KAFKA_PRODUCER_DELIVERY_TIMEOUT_MS` | `30000` | End-to-end delivery timeout. |
| `KAFKA_PRODUCER_REQUEST_TIMEOUT_MS` | `10000` | Per-request broker timeout. |
| `KAFKA_PRODUCER_LINGER_MS` | `10` | Micro-batching window before send. |
| `KAFKA_PRODUCER_COMPRESSION_TYPE` | `snappy` | Message compression codec. |
| `KAFKA_PRODUCER_FLUSH_TIMEOUT_SECONDS` | `30.0` | Graceful shutdown flush timeout. |

---

## 3. Execution Commands

```bash
# Stream simulated events to Kafka (and mirror to JSONL)
python -m src.streaming.run_producer --duration 5 --rate 20 --seed 42 --output logs/streamed.jsonl --no-console

# Ensure M3.2 topics exist first, then stream an exact batch of 50 events
python -m src.streaming.run_producer --ensure-topics --duration 0 --max-events 50 --rate 50 --seed 42 --no-console

# Run all unit & live-broker tests
python -m pytest -v
```

---

## 4. Reliability & Troubleshooting

- **Graceful Shutdown:** `SIGINT`/`SIGTERM` calls `simulator.stop()`, then `producer.close()` invokes `producer.flush(timeout)` so buffered messages complete delivery callbacks before exit.
- **Buffer Full (`BufferError`):** `publish_event()` polls the producer queue up to 5 times to drain in-flight callbacks before failing.
- **`UNKNOWN_TOPIC_OR_PARTITION`:** Topic auto-creation is disabled; pass `--ensure-topics` or run `python -m src.streaming.topics`.
- **Broker Unreachable:** Verify `commercepulse-kafka` is healthy via `docker ps` and `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`.
