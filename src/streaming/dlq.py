"""Dead Letter Queue (DLQ) publisher, resilient retry handler, and replay utility."""

from __future__ import annotations

import base64
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from sqlalchemy.exc import OperationalError

from src.streaming.config import KafkaProducerConfig
from src.streaming.consumer import BatchHandleResult, ConsumedEvent, EventHandler

logger = logging.getLogger(__name__)

DLQ_TOPIC = "commerce.dlq"

TRANSIENT_EXCEPTIONS: tuple[type[BaseException], ...] = (
    ConnectionError,
    TimeoutError,
    OSError,
    BotoCoreError,
    ClientError,
    OperationalError,
    KafkaException,
)


@dataclass
class DLQMetrics:
    """Tracks DLQ publications, DLQ failures, and transient retries."""

    dlq_sent: int = 0
    dlq_publish_failures: int = 0
    dlq_dedup_skipped: int = 0
    retries_attempted: int = 0


def classify_error(raw_bytes: bytes, err_msg: str, exc: BaseException | None = None) -> str:
    """Distinguish permanent validation/JSON errors from transient or processing errors."""
    if exc is not None and isinstance(exc, TRANSIENT_EXCEPTIONS):
        return "TRANSIENT_EXHAUSTED"
    if "Malformed JSON" in err_msg:
        return "MALFORMED_JSON"
    if exc is None:
        return "SCHEMA_VALIDATION"
    return "PROCESSING_ERROR"


def _extract_event_id_and_payload(raw_bytes: bytes) -> tuple[str | None, Any]:
    text = raw_bytes.decode("utf-8", errors="replace")
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            eid = obj.get("event_id")
            return (str(eid) if eid is not None else None), obj
        return None, obj
    except json.JSONDecodeError:
        if "\ufffd" in text:
            return None, {"raw_base64": base64.b64encode(raw_bytes).decode("ascii")}
        return None, text


class DLQPublisher:
    """Publishes failed records to `commerce.dlq` with confirmed delivery before returning."""

    def __init__(
        self,
        producer_config: KafkaProducerConfig,
        *,
        dlq_topic: str = DLQ_TOPIC,
        producer_factory: Callable[[dict[str, object]], Any] | None = None,
    ) -> None:
        self.dlq_topic = dlq_topic
        self.config = producer_config
        factory = producer_factory or Producer
        self._producer = factory(producer_config.to_confluent_dict())
        self._sent_offsets: set[tuple[str, int, int]] = set()
        self.metrics = DLQMetrics()

    def publish_dlq(
        self,
        record: ConsumedEvent,
        *,
        failure_reason: str,
        error_category: str,
        retry_attempts: int = 0,
    ) -> bool:
        """Synchronously publish and confirm a DLQ record. Returns True only if confirmed."""
        offset_key = (record.topic, record.partition, record.offset)
        if offset_key in self._sent_offsets:
            self.metrics.dlq_dedup_skipped += 1
            logger.debug("Skipping duplicate DLQ publish for %s", offset_key)
            return True

        original_event_id, original_payload = _extract_event_id_and_payload(record.raw_value)
        dlq_key = original_event_id or f"{record.topic}:{record.partition}:{record.offset}"
        dlq_message = {
            "original_event_id": original_event_id,
            "source_topic": record.topic,
            "source_partition": record.partition,
            "source_offset": record.offset,
            "failure_reason": failure_reason,
            "error_category": error_category,
            "failure_timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "retry_attempts": retry_attempts,
            "original_payload": original_payload,
        }
        payload_bytes = json.dumps(dlq_message, separators=(",", ":")).encode("utf-8")

        delivery_error: list[Any] = []

        def _on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                delivery_error.append(err)

        try:
            self._producer.produce(
                topic=self.dlq_topic,
                key=dlq_key.encode("utf-8"),
                value=payload_bytes,
                on_delivery=_on_delivery,
            )
            remaining = int(self._producer.flush(self.config.flush_timeout_seconds))
            if remaining > 0 or delivery_error:
                self.metrics.dlq_publish_failures += 1
                logger.error(
                    "DLQ delivery failed for %s[%d]@%d (remaining=%d, err=%s)",
                    record.topic,
                    record.partition,
                    record.offset,
                    remaining,
                    delivery_error,
                )
                return False

            self._sent_offsets.add(offset_key)
            self.metrics.dlq_sent += 1
            logger.warning(
                "Routed %s[%d]@%d (event_id=%s, category=%s) to %s",
                record.topic,
                record.partition,
                record.offset,
                original_event_id,
                error_category,
                self.dlq_topic,
            )
            return True
        except Exception as exc:
            self.metrics.dlq_publish_failures += 1
            logger.error(
                "Exception publishing to %s for %s[%d]@%d: %s",
                self.dlq_topic,
                record.topic,
                record.partition,
                record.offset,
                exc,
            )
            return False

    def close(self) -> None:
        self._producer.flush(self.config.flush_timeout_seconds)


class ResilientDLQHandler:
    """Wraps an `EventHandler` with transient retries and confirmed DLQ routing."""

    def __init__(
        self,
        inner_handler: EventHandler,
        dlq_publisher: DLQPublisher,
        *,
        max_retries: int = 3,
        retry_delay_seconds: float = 1.0,
    ) -> None:
        self.inner_handler = inner_handler
        self.dlq_publisher = dlq_publisher
        self.max_retries = max_retries
        self.retry_delay_seconds = retry_delay_seconds

    def _route_to_dlq(
        self,
        result: BatchHandleResult,
        record: ConsumedEvent,
        *,
        failure_reason: str,
        error_category: str,
        retry_attempts: int,
    ) -> None:
        ok = self.dlq_publisher.publish_dlq(
            record,
            failure_reason=failure_reason,
            error_category=error_category,
            retry_attempts=retry_attempts,
        )
        if ok:
            result.dlq_routed.append(record)
        else:
            result.failed.append((record, f"DLQ publish failed: {failure_reason}"))

    def handle_batch(self, records: list[ConsumedEvent]) -> BatchHandleResult:
        result = BatchHandleResult()
        if not records:
            return result

        valid_records: list[ConsumedEvent] = []
        for rec in records:
            if rec.envelope is None:
                reason = rec.validation_error or "Unknown validation error"
                category = classify_error(rec.raw_value, reason, exc=None)
                self._route_to_dlq(
                    result,
                    rec,
                    failure_reason=reason,
                    error_category=category,
                    retry_attempts=0,
                )
            else:
                valid_records.append(rec)

        if not valid_records:
            return result

        pending = list(valid_records)
        attempt = 0
        while pending:
            attempt += 1
            try:
                inner_res = self.inner_handler.handle_batch(pending)
                result.succeeded.extend(inner_res.succeeded)

                if not inner_res.failed:
                    break

                # Retry failed subset if retries remain; otherwise send to DLQ
                if attempt <= self.max_retries:
                    self.dlq_publisher.metrics.retries_attempted += 1
                    sleep_for = self.retry_delay_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "Retrying %d failed record(s) (attempt %d/%d) in %.2fs",
                        len(inner_res.failed),
                        attempt,
                        self.max_retries,
                        sleep_for,
                    )
                    if sleep_for > 0:
                        time.sleep(sleep_for)
                    pending = [rec for rec, _ in inner_res.failed]
                else:
                    for rec, reason in inner_res.failed:
                        self._route_to_dlq(
                            result,
                            rec,
                            failure_reason=reason,
                            error_category="TRANSIENT_EXHAUSTED",
                            retry_attempts=attempt - 1,
                        )
                    break
            except TRANSIENT_EXCEPTIONS as exc:
                if attempt <= self.max_retries:
                    self.dlq_publisher.metrics.retries_attempted += 1
                    sleep_for = self.retry_delay_seconds * (2 ** (attempt - 1))
                    logger.warning(
                        "Transient handler exception on attempt %d/%d: %s",
                        attempt,
                        self.max_retries,
                        exc,
                    )
                    if sleep_for > 0:
                        time.sleep(sleep_for)
                else:
                    for rec in pending:
                        self._route_to_dlq(
                            result,
                            rec,
                            failure_reason=str(exc),
                            error_category="TRANSIENT_EXHAUSTED",
                            retry_attempts=attempt - 1,
                        )
                    break
            except Exception as exc:
                # Permanent / unexpected processing exception -> route directly to DLQ
                for rec in pending:
                    self._route_to_dlq(
                        result,
                        rec,
                        failure_reason=str(exc),
                        error_category="PROCESSING_ERROR",
                        retry_attempts=attempt - 1,
                    )
                break

        return result

    def on_rebalance_revoke(self) -> None:
        self.inner_handler.on_rebalance_revoke()

    def close(self) -> None:
        try:
            self.inner_handler.close()
        finally:
            self.dlq_publisher.close()


def read_dlq_messages(
    bootstrap_servers: str,
    *,
    dlq_topic: str = DLQ_TOPIC,
    max_messages: int = 50,
    timeout_seconds: float = 3.0,
) -> list[dict[str, Any]]:
    """Utility to inspect DLQ records from `commerce.dlq` without committing offsets."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"dlq-inspector-{int(time.time())}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    records: list[dict[str, Any]] = []
    try:
        consumer.subscribe([dlq_topic])
        deadline = time.monotonic() + timeout_seconds
        while len(records) < max_messages and time.monotonic() < deadline:
            msg = consumer.poll(timeout=0.5)
            if msg is None:
                continue
            if msg.error() is not None:
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    break
                continue
            records.append(json.loads((msg.value() or b"{}").decode("utf-8")))
    finally:
        consumer.close()
    return records
