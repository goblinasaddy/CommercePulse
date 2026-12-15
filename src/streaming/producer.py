"""Reliable Kafka event producer with M3.2 validation, callbacks, and observability."""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable

from confluent_kafka import KafkaException, Producer

from src.streaming.config import KafkaProducerConfig
from src.streaming.schemas import EventEnvelope
from src.streaming.validator import (
    EventValidationError,
    get_partition_key,
    get_topic_for_event_type,
    validate_event,
)

logger = logging.getLogger(__name__)


@dataclass
class ProducerMetrics:
    """Thread-safe delivery and latency metrics tracked by `CommerceKafkaProducer`."""

    attempted: int = 0
    delivered: int = 0
    failed: int = 0
    events_by_topic: Counter[str] = field(default_factory=Counter)
    latencies_ms: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def avg_latency_ms(self) -> float:
        return (sum(self.latencies_ms) / len(self.latencies_ms)) if self.latencies_ms else 0.0

    @property
    def max_latency_ms(self) -> float:
        return max(self.latencies_ms) if self.latencies_ms else 0.0


class CommerceKafkaProducer:
    """Validates, partitions, serializes, and reliably publishes CommercePulse events to Kafka."""

    def __init__(
        self,
        config: KafkaProducerConfig,
        *,
        producer_factory: Callable[[dict[str, object]], Any] | None = None,
    ) -> None:
        self.config = config
        factory = producer_factory or Producer
        self._producer = factory(config.to_confluent_dict())
        self._lock = threading.Lock()
        self.metrics = ProducerMetrics()

    def _make_delivery_callback(
        self,
        *,
        target_topic: str,
        event_id: str,
        enqueued_at: float,
    ) -> Callable[[Any, Any], None]:
        def _on_delivery(err: Any, msg: Any) -> None:
            latency_ms = (time.perf_counter() - enqueued_at) * 1000.0
            with self._lock:
                if err is not None:
                    self.metrics.failed += 1
                    err_text = f"event_id={event_id}, topic={target_topic}: {err}"
                    self.metrics.errors.append(err_text)
                    logger.error("Kafka delivery failed (%s)", err_text)
                else:
                    self.metrics.delivered += 1
                    topic_name = msg.topic() if msg is not None else target_topic
                    self.metrics.events_by_topic[topic_name] += 1
                    self.metrics.latencies_ms.append(latency_ms)

        return _on_delivery

    def publish_event(self, event: EventEnvelope | dict[str, Any] | str | bytes) -> EventEnvelope:
        """Validate an event and enqueue it to its configured Kafka topic and partition key."""
        envelope = (
            event
            if isinstance(event, EventEnvelope)
            else validate_event(event)
        )

        topic = get_topic_for_event_type(envelope.event_type, envelope.event_version)
        key = get_partition_key(envelope)
        payload_bytes = envelope.to_json().encode("utf-8")

        with self._lock:
            self.metrics.attempted += 1

        enqueued_at = time.perf_counter()
        callback = self._make_delivery_callback(
            target_topic=topic,
            event_id=str(envelope.event_id),
            enqueued_at=enqueued_at,
        )

        max_buffer_retries = 5
        for attempt in range(1, max_buffer_retries + 1):
            try:
                self._producer.produce(
                    topic=topic,
                    key=key.encode("utf-8"),
                    value=payload_bytes,
                    on_delivery=callback,
                )
                self._producer.poll(0)
                return envelope
            except BufferError:
                if attempt == max_buffer_retries:
                    with self._lock:
                        self.metrics.failed += 1
                        msg = f"Local producer queue full after {max_buffer_retries} polls (event_id={envelope.event_id})"
                        self.metrics.errors.append(msg)
                    logger.error(msg)
                    raise
                logger.warning("Producer buffer full; polling to drain queue (attempt %d)", attempt)
                self._producer.poll(0.2)
            except (KafkaException, Exception) as exc:
                with self._lock:
                    self.metrics.failed += 1
                    msg = f"Produce error for event_id={envelope.event_id}, topic={topic}: {exc}"
                    self.metrics.errors.append(msg)
                logger.error(msg)
                raise

        return envelope

    def flush(self, timeout_seconds: float | None = None) -> int:
        """Flush all buffered messages and trigger pending delivery callbacks."""
        timeout = self.config.flush_timeout_seconds if timeout_seconds is None else timeout_seconds
        remaining = int(self._producer.flush(timeout))
        if remaining > 0:
            logger.warning(
                "%d message(s) remained unflushed after %.1fs timeout",
                remaining,
                timeout,
            )
        return remaining

    def close(self, timeout_seconds: float | None = None) -> ProducerMetrics:
        """Gracefully flush pending events and return final `ProducerMetrics`."""
        self.flush(timeout_seconds=timeout_seconds)
        return self.metrics
