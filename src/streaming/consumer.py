"""Reusable Kafka consumer with M3.2 validation, manual offset commits, and metrics."""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Protocol

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from src.streaming.config import KafkaConsumerConfig
from src.streaming.schemas import EventEnvelope
from src.streaming.validator import validate_event_safe

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ConsumedEvent:
    """Normalized record delivered to an `EventHandler`."""

    topic: str
    partition: int
    offset: int
    key: str | None
    raw_value: bytes
    envelope: EventEnvelope | None
    validation_error: str | None
    received_at: datetime


@dataclass
class BatchHandleResult:
    """Outcome returned by `EventHandler.handle_batch` controlling manual offset commits."""

    succeeded: list[ConsumedEvent] = field(default_factory=list)
    dlq_routed: list[ConsumedEvent] = field(default_factory=list)
    failed: list[tuple[ConsumedEvent, str]] = field(default_factory=list)


class EventHandler(Protocol):
    """Pluggable business-processing interface decoupled from Kafka polling."""

    def handle_batch(self, records: list[ConsumedEvent]) -> BatchHandleResult: ...

    def on_rebalance_revoke(self) -> None: ...

    def close(self) -> None: ...


class LoggingEventHandler:
    """Initial M3.5 handler that logs validated events and flags malformed ones."""

    def handle_batch(self, records: list[ConsumedEvent]) -> BatchHandleResult:
        result = BatchHandleResult()
        for rec in records:
            if rec.envelope is None:
                reason = rec.validation_error or "Unknown validation error"
                logger.error(
                    "Invalid event on %s[%d]@%d: %s",
                    rec.topic,
                    rec.partition,
                    rec.offset,
                    reason,
                )
                result.failed.append((rec, reason))
                continue

            logger.info(
                "Processed %s (event_id=%s) from %s[%d]@%d",
                rec.envelope.event_type,
                rec.envelope.event_id,
                rec.topic,
                rec.partition,
                rec.offset,
            )
            result.succeeded.append(rec)
        return result

    def on_rebalance_revoke(self) -> None:
        return None

    def close(self) -> None:
        return None


@dataclass
class ConsumerMetrics:
    """Observability counters, latency tracking, and per-partition consumer lag."""

    consumed: int = 0
    processed: int = 0
    failed: int = 0
    broker_errors: int = 0
    commits: int = 0
    events_by_topic: Counter[str] = field(default_factory=Counter)
    latencies_ms: list[float] = field(default_factory=list)
    lag_by_partition: dict[str, int] = field(default_factory=dict)

    @property
    def avg_latency_ms(self) -> float:
        return (sum(self.latencies_ms) / len(self.latencies_ms)) if self.latencies_ms else 0.0

    @property
    def max_latency_ms(self) -> float:
        return max(self.latencies_ms) if self.latencies_ms else 0.0


class CommerceKafkaConsumer:
    """Consumes domain topics, validates messages, delegates to `EventHandler`, and manually commits."""

    def __init__(
        self,
        config: KafkaConsumerConfig,
        handler: EventHandler,
        *,
        consumer_factory: Callable[[dict[str, object]], Any] | None = None,
    ) -> None:
        self.config = config
        self.handler = handler
        factory = consumer_factory or Consumer
        self._consumer = factory(config.to_confluent_dict())
        self._stop_event = threading.Event()
        self.metrics = ConsumerMetrics()

    def stop(self) -> None:
        """Signal the consumer loop to flush current batch and exit gracefully."""
        self._stop_event.set()

    def _on_assign(self, _consumer: Any, partitions: list[TopicPartition]) -> None:
        assigned = [f"{p.topic}[{p.partition}]" for p in partitions]
        logger.info("Assigned Kafka partitions: %s", assigned)

    def _on_revoke(self, _consumer: Any, partitions: list[TopicPartition]) -> None:
        revoked = [f"{p.topic}[{p.partition}]" for p in partitions]
        logger.info("Revoking Kafka partitions: %s", revoked)
        self.handler.on_rebalance_revoke()

    def _update_lag(self, rec: ConsumedEvent) -> None:
        try:
            low, high = self._consumer.get_watermark_offsets(
                TopicPartition(rec.topic, rec.partition),
                timeout=0.5,
                cached=True,
            )
            if high >= 0:
                lag = max(0, high - (rec.offset + 1))
                self.metrics.lag_by_partition[f"{rec.topic}[{rec.partition}]"] = lag
        except Exception:
            # Lag inspection is best-effort and must not break consumption
            pass

    def _commit_offsets(self, records: list[ConsumedEvent], blocked_partitions: set[tuple[str, int]]) -> None:
        """Manually commit `offset + 1` per partition only for partitions without unpersisted failures."""
        max_offsets: dict[tuple[str, int], int] = {}
        for rec in records:
            tp = (rec.topic, rec.partition)
            if tp in blocked_partitions:
                continue
            if tp not in max_offsets or rec.offset > max_offsets[tp]:
                max_offsets[tp] = rec.offset

        if not max_offsets:
            return

        tp_list = [
            TopicPartition(topic, partition, offset + 1)
            for (topic, partition), offset in max_offsets.items()
        ]
        self._consumer.commit(offsets=tp_list, asynchronous=False)
        self.metrics.commits += 1

    def _flush_batch(self, batch: list[ConsumedEvent]) -> None:
        if not batch:
            return

        t0 = time.perf_counter()
        result = self.handler.handle_batch(batch)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        self.metrics.processed += len(result.succeeded)
        self.metrics.failed += len(result.failed) + len(result.dlq_routed)
        if result.succeeded:
            self.metrics.latencies_ms.append(elapsed_ms)

        # Never advance offset on a partition that has unhandled/unpersisted failures;
        # records confirmed in Bronze (`succeeded`) OR confirmed in DLQ (`dlq_routed`) are safe to commit.
        blocked = {(rec.topic, rec.partition) for rec, _ in result.failed}
        committable = result.succeeded + result.dlq_routed
        self._commit_offsets(committable, blocked)

    def run(
        self,
        *,
        max_messages: int | None = None,
        duration_seconds: float | None = None,
    ) -> ConsumerMetrics:
        """Subscribe and poll until `max_messages`, `duration_seconds`, or `stop()`."""
        self._consumer.subscribe(
            list(self.config.topics),
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )

        buffer: list[ConsumedEvent] = []
        last_flush = time.monotonic()
        t_start = time.monotonic()

        try:
            while not self._stop_event.is_set():
                if max_messages is not None and self.metrics.consumed >= max_messages:
                    break
                if (
                    duration_seconds is not None
                    and duration_seconds > 0
                    and (time.monotonic() - t_start) >= duration_seconds
                ):
                    break

                msg = self._consumer.poll(timeout=self.config.poll_timeout_seconds)
                now = time.monotonic()

                if msg is not None:
                    err = msg.error()
                    if err is not None:
                        if err.code() != KafkaError._PARTITION_EOF:
                            self.metrics.broker_errors += 1
                            logger.error("Kafka consumer error: %s", err)
                    else:
                        raw_bytes = msg.value() or b""
                        key_bytes = msg.key()
                        key_str = key_bytes.decode("utf-8", errors="replace") if key_bytes else None
                        outcome = validate_event_safe(raw_bytes)
                        rec = ConsumedEvent(
                            topic=msg.topic(),
                            partition=msg.partition(),
                            offset=msg.offset(),
                            key=key_str,
                            raw_value=raw_bytes,
                            envelope=outcome.event,
                            validation_error=outcome.error_message,
                            received_at=datetime.now(timezone.utc),
                        )
                        self.metrics.consumed += 1
                        self.metrics.events_by_topic[rec.topic] += 1
                        self._update_lag(rec)
                        buffer.append(rec)

                should_flush = len(buffer) >= self.config.batch_size or (
                    buffer and (now - last_flush) >= self.config.batch_flush_interval_seconds
                )
                if should_flush:
                    self._flush_batch(buffer)
                    buffer.clear()
                    last_flush = time.monotonic()

            if buffer:
                self._flush_batch(buffer)
                buffer.clear()
        except KafkaException as exc:
            logger.error("Fatal Kafka consumer exception: %s", exc)
            raise
        finally:
            try:
                self.handler.close()
            finally:
                self._consumer.close()

        return self.metrics
