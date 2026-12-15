"""Reusable event validation and Kafka topic/key routing helpers."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from pydantic import ValidationError

from src.streaming.schemas import EVENT_SCHEMA_REGISTRY, EventEnvelope


class EventValidationError(ValueError):
    """Raised when an event fails envelope or domain payload validation."""


@dataclass(frozen=True)
class ValidationOutcome:
    """Non-throwing validation result with ready-to-route DLQ payload on failure."""

    is_valid: bool
    event: EventEnvelope | None = None
    error_message: str | None = None
    dlq_payload: dict[str, Any] | None = None


def validate_event(raw_event: dict[str, Any] | str | bytes) -> EventEnvelope:
    """Parse and validate a raw event dict or JSON string/bytes.

    Raises `EventValidationError` with actionable field-level details on failure.
    """
    payload: Any
    if isinstance(raw_event, (str, bytes)):
        try:
            payload = json.loads(raw_event)
        except json.JSONDecodeError as exc:
            raise EventValidationError(f"Malformed JSON payload: {exc}") from exc
    else:
        payload = raw_event

    if not isinstance(payload, dict):
        raise EventValidationError("Event payload must decode to a JSON object.")

    try:
        return EventEnvelope.model_validate(payload)
    except ValidationError as exc:
        errors = []
        for err in exc.errors():
            loc = ".".join(str(p) for p in err["loc"]) if err.get("loc") else "envelope"
            errors.append(f"{loc}: {err['msg']}")
        raise EventValidationError("; ".join(errors)) from exc


def validate_event_safe(raw_event: dict[str, Any] | str | bytes) -> ValidationOutcome:
    """Validate an event without raising, producing a DLQ-ready record if invalid."""
    try:
        envelope = validate_event(raw_event)
        return ValidationOutcome(is_valid=True, event=envelope)
    except EventValidationError as exc:
        original_event_id: str | None = None
        if isinstance(raw_event, dict):
            raw_id = raw_event.get("event_id")
            original_event_id = str(raw_id) if raw_id is not None else None
        dlq_record = {
            "original_event_id": original_event_id,
            "failed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "error_message": str(exc),
            "raw_payload": raw_event if isinstance(raw_event, dict) else str(raw_event),
        }
        return ValidationOutcome(
            is_valid=False,
            error_message=str(exc),
            dlq_payload=dlq_record,
        )


def get_topic_for_event_type(event_type: str, event_version: str = "1.0") -> str:
    """Return the target Kafka topic for a given `(event_type, event_version)`."""
    spec = EVENT_SCHEMA_REGISTRY.get((event_type, event_version))
    if spec is None:
        raise EventValidationError(
            f"No topic mapping registered for ({event_type!r}, {event_version!r})."
        )
    return spec[1]


def get_partition_key(event: EventEnvelope) -> str:
    """Extract the Kafka partition key for a validated `EventEnvelope`."""
    spec = EVENT_SCHEMA_REGISTRY.get((event.event_type, event.event_version))
    if spec is None:
        raise EventValidationError(
            f"No partition key registered for ({event.event_type!r}, {event.event_version!r})."
        )
    _, _, key_field = spec
    key_value = event.data.get(key_field)
    if not key_value:
        raise EventValidationError(
            f"Missing partition key field '{key_field}' in {event.event_type} payload."
        )
    return str(key_value)
