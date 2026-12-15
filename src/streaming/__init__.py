"""CommercePulse M3 Kafka topic definitions, event schemas, validation, and producer."""

from src.streaming.config import KafkaProducerConfig, load_kafka_producer_config
from src.streaming.producer import CommerceKafkaProducer, ProducerMetrics
from src.streaming.schemas import EventEnvelope, SUPPORTED_EVENT_TYPES
from src.streaming.topics import COMMERCE_TOPICS, TopicConfig, ensure_topics
from src.streaming.validator import (
    EventValidationError,
    ValidationOutcome,
    get_partition_key,
    get_topic_for_event_type,
    validate_event,
    validate_event_safe,
)

__all__ = [
    "COMMERCE_TOPICS",
    "CommerceKafkaProducer",
    "EventEnvelope",
    "EventValidationError",
    "KafkaProducerConfig",
    "ProducerMetrics",
    "SUPPORTED_EVENT_TYPES",
    "TopicConfig",
    "ValidationOutcome",
    "ensure_topics",
    "get_partition_key",
    "get_topic_for_event_type",
    "load_kafka_producer_config",
    "validate_event",
    "validate_event_safe",
]
