# CommercePulse — M3.3 Standalone E-Commerce Event Simulator

> **Modules:** `src/simulator/` ([config.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/simulator/config.py), [catalog.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/simulator/catalog.py), [engine.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/simulator/engine.py), [run_simulator.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/simulator/run_simulator.py))  
> **Kafka Dependency:** None (standalone generator; validates every event against M3.2 schemas in [validator.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/streaming/validator.py)).

---

## 1. Design & Lifecycle Consistency

The simulator maintains an in-memory `EntityCatalog` (Olist-shaped 32-hex `customer_id`, `seller_id`, `product_id`, Brazilian states, BRL fixed-point prices, and mutable stock levels) and enforces valid order/payment/inventory state machines:

- **Customer Journey:** `product_viewed` → `product_added_to_cart` → `checkout_started` → `order_created`
- **Order & Payment Lifecycle:** `order_created` → `payment_initiated` → either `payment_completed` (`stock_reserved` → `stock_decreased` → `order_shipped` → `order_delivered`) or `payment_failed` → `order_cancelled`.
- **Inventory & Refunds:** `stock_increased` (scheduled or auto-replenishment before reservation), `payment_refunded` (only on completed, non-refunded orders).
- **Schema Compliance:** Every emitted event is validated through `src.streaming.validator.validate_event()` before being written to console or JSONL.

---

## 2. Configuration Options (`SimulationConfig` / CLI)

| CLI Flag | Config Field | Default | Description |
| --- | --- | --- | --- |
| `--duration` | `duration_seconds` | `5.0` | Simulation run time in seconds (`0` = run until `--max-events` or `Ctrl+C`). |
| `--rate` | `events_per_second` | `10.0` | Target emission rate (events/sec). |
| `--seed` | `seed` | `42` | Random seed for deterministic UUIDs, timestamps, and payloads. |
| `--max-events` | `max_events` | `None` | Optional cap on total events emitted. |
| `--output` | `output_path` | `None` | Optional JSONL output file path. |
| `--no-console` | `console_output` | `True` | Suppress printing JSON lines to stdout. |
| `--log-level` | `log_level` | `INFO` | Python logging level. |

---

## 3. Usage Examples

```bash
# 1. Run for 3 seconds at 20 events/sec, writing JSONL and suppressing console spam
python -m src.simulator.run_simulator --duration 3 --rate 20 --seed 42 --output logs/simulated_events.jsonl --no-console

# 2. Generate an exact reproducible batch of 50 events to console and file
python -m src.simulator.run_simulator --duration 0 --max-events 50 --rate 100 --seed 42 --output logs/sample_50.jsonl

# 3. Run automated tests
python -m pytest -v
```
