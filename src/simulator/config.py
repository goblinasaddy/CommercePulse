"""Configuration model for the CommercePulse e-commerce event simulator."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_FLOW_WEIGHTS: dict[str, float] = {
    "customer_journey": 0.40,
    "order_lifecycle": 0.45,
    "inventory_restock": 0.10,
    "payment_refund": 0.05,
}


@dataclass(frozen=True)
class SimulationConfig:
    """Runtime parameters controlling event rate, duration, reproducibility, and outputs."""

    duration_seconds: float = 5.0
    events_per_second: float = 10.0
    seed: int | None = 42
    max_events: int | None = None
    output_path: Path | None = None
    console_output: bool = True
    producer_name: str = "commercepulse-event-simulator"
    flow_weights: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_FLOW_WEIGHTS))
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        if self.duration_seconds < 0:
            raise ValueError("duration_seconds must be >= 0.")
        if self.events_per_second <= 0:
            raise ValueError("events_per_second must be > 0.")
        if self.max_events is not None and self.max_events < 0:
            raise ValueError("max_events must be >= 0.")
        if not self.producer_name.strip():
            raise ValueError("producer_name cannot be empty.")
        allowed_flows = set(DEFAULT_FLOW_WEIGHTS.keys())
        unknown = set(self.flow_weights.keys()) - allowed_flows
        if unknown:
            raise ValueError(f"Unknown flow_weights key(s): {sorted(unknown)}")
        if any(w < 0 for w in self.flow_weights.values()):
            raise ValueError("flow_weights values must be >= 0.")
        if sum(self.flow_weights.values()) <= 0:
            raise ValueError("Sum of flow_weights must be > 0.")
