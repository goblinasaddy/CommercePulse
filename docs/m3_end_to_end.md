# CommercePulse — M3.8 End-to-End Streaming Pipeline

> **Integrated Entrypoint:** [run_streaming_pipeline.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/run_streaming_pipeline.py)  
> **Producer Entrypoint:** [run_producer.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/run_producer.py)

---

## 1. End-to-End Execution Flow

1. **Start infrastructure:** `docker compose -f docker/docker-compose.yml up -d --wait`
2. **Start integrated streaming consumer:**
   ```bash
   python -m src.streaming.run_streaming_pipeline --ensure-topics --duration 30
   ```
3. **Run simulator + Kafka producer (in another terminal):**
   ```bash
   python -m src.streaming.run_producer --duration 15 --rate 20 --seed 42 --no-console
   ```

Valid events flow `Simulator → Producer → Kafka → Consumer → MinIO Bronze Parquet (Snappy)`; malformed/unprocessable events flow `Consumer → Retry → commerce.dlq`, and Kafka offsets are committed manually only after confirmed Bronze persistence or confirmed DLQ publication.
