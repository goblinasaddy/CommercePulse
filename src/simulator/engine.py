"""Standalone e-commerce event simulation engine producing M3.2-validated events."""

from __future__ import annotations

import logging
import random
import threading
import time
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

from src.simulator.catalog import EntityCatalog, OrderLifecycleState
from src.simulator.config import SimulationConfig
from src.streaming.schemas import EventEnvelope
from src.streaming.validator import get_topic_for_event_type, validate_event

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SimulationSummary:
    """Summary metrics returned when a simulation run finishes or stops."""

    total_events: int
    events_by_type: dict[str, int]
    events_by_topic: dict[str, int]
    elapsed_seconds: float
    stopped_early: bool
    output_path: Path | None


class EcommerceEventSimulator:
    """Generates reproducible, lifecycle-consistent e-commerce events independent of Kafka."""

    def __init__(self, config: SimulationConfig) -> None:
        self.config = config
        self._rng = random.Random(config.seed)
        self._catalog = EntityCatalog(self._rng)
        self._stop_event = threading.Event()
        # Deterministic virtual clock starting at fixed anchor when seeded for reproducibility
        self._sim_clock = (
            datetime(2026, 12, 15, 10, 0, 0, tzinfo=timezone.utc)
            if config.seed is not None
            else datetime.now(timezone.utc)
        )

    def stop(self) -> None:
        """Signal the simulator to stop gracefully after the current event."""
        self._stop_event.set()

    def _next_uuid(self) -> str:
        return str(uuid.UUID(int=self._rng.getrandbits(128), version=4))

    def _next_hex32(self) -> str:
        return f"{self._rng.getrandbits(128):032x}"

    def _next_ts(self) -> datetime:
        self._sim_clock = self._sim_clock + timedelta(milliseconds=self._rng.randint(50, 500))
        return self._sim_clock

    def _build_envelope(self, event_type: str, data: dict[str, Any]) -> EventEnvelope:
        raw = {
            "event_id": self._next_uuid(),
            "event_type": event_type,
            "event_version": "1.0",
            "event_timestamp": self._next_ts().isoformat().replace("+00:00", "Z"),
            "producer": self.config.producer_name,
            "data": data,
        }
        return validate_event(raw)

    def _emit_customer_journey(self) -> list[EventEnvelope]:
        customer = self._rng.choice(self._catalog.customers)
        product = self._rng.choice(self._catalog.products)
        session_id = f"sess-{self._next_hex32()[:12]}"
        events: list[EventEnvelope] = []

        events.append(
            self._build_envelope(
                "product_viewed",
                {
                    "customer_id": customer.customer_id,
                    "product_id": product.product_id,
                    "category_name": product.category_name,
                    "session_id": session_id,
                    "referrer": self._rng.choice(["search", "home_banner", "category_page", "direct"]),
                },
            )
        )

        if self._rng.random() < 0.75:
            qty = 1
            events.append(
                self._build_envelope(
                    "product_added_to_cart",
                    {
                        "customer_id": customer.customer_id,
                        "product_id": product.product_id,
                        "quantity": qty,
                        "unit_price": f"{product.unit_price:.2f}",
                        "currency": "BRL",
                        "seller_id": product.seller_id,
                        "session_id": session_id,
                    },
                )
            )

            if self._rng.random() < 0.70:
                cart_total = product.unit_price + product.freight_value
                events.append(
                    self._build_envelope(
                        "checkout_started",
                        {
                            "customer_id": customer.customer_id,
                            "cart_item_count": 1,
                            "cart_total": f"{cart_total:.2f}",
                            "currency": "BRL",
                            "session_id": session_id,
                            "product_ids": [product.product_id],
                        },
                    )
                )
                events.append(self._create_new_order(customer, [(product, qty)]))

        return events

    def _create_new_order(self, customer, items: list[tuple[Any, int]]) -> EventEnvelope:
        order_id = self._next_hex32()
        line_items_payload = []
        total = Decimal("0.00")
        for idx, (product, _qty) in enumerate(items, start=1):
            total += product.unit_price + product.freight_value
            line_items_payload.append(
                {
                    "order_item_id": idx,
                    "product_id": product.product_id,
                    "seller_id": product.seller_id,
                    "unit_price": f"{product.unit_price:.2f}",
                    "freight_value": f"{product.freight_value:.2f}",
                }
            )

        payment_type = self._rng.choice(["credit_card", "boleto", "voucher", "debit_card"])
        installments = self._rng.randint(1, 10) if payment_type == "credit_card" else 1
        order_state = OrderLifecycleState(
            order_id=order_id,
            customer=customer,
            items=items,
            total_amount=total,
            payment_type=payment_type,
            payment_installments=installments,
            stage="created",
        )
        self._catalog.orders.append(order_state)

        est_date = (self._sim_clock + timedelta(days=self._rng.randint(5, 18))).date()
        return self._build_envelope(
            "order_created",
            {
                "order_id": order_id,
                "customer_id": customer.customer_id,
                "order_status": "created",
                "items": line_items_payload,
                "total_amount": f"{total:.2f}",
                "currency": "BRL",
                "estimated_delivery_date": est_date.isoformat(),
                "customer_state": customer.state,
            },
        )

    def _emit_order_lifecycle_step(self) -> list[EventEnvelope]:
        active = [
            o for o in self._catalog.orders if o.stage not in {"delivered", "cancelled"}
        ]
        if not active:
            customer = self._rng.choice(self._catalog.customers)
            product = self._rng.choice(self._catalog.products)
            return [self._create_new_order(customer, [(product, 1)])]

        order = self._rng.choice(active)
        events: list[EventEnvelope] = []

        if order.stage == "created":
            order.stage = "payment_initiated"
            events.append(
                self._build_envelope(
                    "payment_initiated",
                    {
                        "order_id": order.order_id,
                        "payment_sequential": 1,
                        "payment_type": order.payment_type,
                        "payment_installments": order.payment_installments,
                        "payment_value": f"{order.total_amount:.2f}",
                        "currency": "BRL",
                        "customer_id": order.customer.customer_id,
                    },
                )
            )
        elif order.stage == "payment_initiated":
            if self._rng.random() < 0.90:
                order.stage = "payment_completed"
                self._catalog.refundable_orders.append(order)
                events.append(
                    self._build_envelope(
                        "payment_completed",
                        {
                            "order_id": order.order_id,
                            "payment_sequential": 1,
                            "payment_type": order.payment_type,
                            "payment_installments": order.payment_installments,
                            "payment_value": f"{order.total_amount:.2f}",
                            "currency": "BRL",
                            "completed_at": self._next_ts().isoformat().replace("+00:00", "Z"),
                            "transaction_id": f"tx-{self._next_hex32()[:16]}",
                        },
                    )
                )
            else:
                order.stage = "cancelled"
                events.append(
                    self._build_envelope(
                        "payment_failed",
                        {
                            "order_id": order.order_id,
                            "payment_sequential": 1,
                            "payment_type": order.payment_type,
                            "payment_value": f"{order.total_amount:.2f}",
                            "currency": "BRL",
                            "failed_at": self._next_ts().isoformat().replace("+00:00", "Z"),
                            "failure_reason": "issuer_declined",
                            "error_code": "DECLINED_05",
                            "retryable": False,
                        },
                    )
                )
                events.append(
                    self._build_envelope(
                        "order_cancelled",
                        {
                            "order_id": order.order_id,
                            "customer_id": order.customer.customer_id,
                            "order_status": "canceled",
                            "cancelled_at": self._next_ts().isoformat().replace("+00:00", "Z"),
                            "cancellation_reason": "payment_failed",
                            "cancelled_by": "system",
                        },
                    )
                )
        elif order.stage == "payment_completed":
            order.stage = "stock_reserved"
            for product, qty in order.items:
                if product.stock_level < qty:
                    restock = self._rng.randint(20, 50)
                    product.stock_level += restock
                    events.append(
                        self._build_envelope(
                            "stock_increased",
                            {
                                "product_id": product.product_id,
                                "quantity_delta": restock,
                                "new_stock_level": product.stock_level,
                                "seller_id": product.seller_id,
                                "reason": "auto_replenishment",
                            },
                        )
                    )
                product.stock_level -= qty
                events.append(
                    self._build_envelope(
                        "stock_reserved",
                        {
                            "product_id": product.product_id,
                            "order_id": order.order_id,
                            "quantity_reserved": qty,
                            "available_stock_after": product.stock_level,
                            "seller_id": product.seller_id,
                        },
                    )
                )
        elif order.stage == "stock_reserved":
            order.stage = "stock_decreased"
            for product, qty in order.items:
                events.append(
                    self._build_envelope(
                        "stock_decreased",
                        {
                            "product_id": product.product_id,
                            "quantity_delta": qty,
                            "new_stock_level": product.stock_level,
                            "seller_id": product.seller_id,
                            "order_id": order.order_id,
                            "reason": "order_fulfillment",
                        },
                    )
                )
        elif order.stage == "stock_decreased":
            order.stage = "shipped"
            events.append(
                self._build_envelope(
                    "order_shipped",
                    {
                        "order_id": order.order_id,
                        "customer_id": order.customer.customer_id,
                        "order_status": "shipped",
                        "shipped_at": self._next_ts().isoformat().replace("+00:00", "Z"),
                        "carrier_name": self._rng.choice(["Correios", "Jadlog", "Loggi"]),
                        "tracking_code": f"BR{self._rng.randint(100000000, 999999999)}",
                    },
                )
            )
        elif order.stage == "shipped":
            order.stage = "delivered"
            events.append(
                self._build_envelope(
                    "order_delivered",
                    {
                        "order_id": order.order_id,
                        "customer_id": order.customer.customer_id,
                        "order_status": "delivered",
                        "delivered_at": self._next_ts().isoformat().replace("+00:00", "Z"),
                        "is_late": False,
                    },
                )
            )

        return events

    def _emit_inventory_restock(self) -> list[EventEnvelope]:
        product = self._rng.choice(self._catalog.products)
        delta = self._rng.randint(5, 40)
        product.stock_level += delta
        return [
            self._build_envelope(
                "stock_increased",
                {
                    "product_id": product.product_id,
                    "quantity_delta": delta,
                    "new_stock_level": product.stock_level,
                    "seller_id": product.seller_id,
                    "reason": "scheduled_restock",
                },
            )
        ]

    def _emit_payment_refund(self) -> list[EventEnvelope]:
        candidates = [o for o in self._catalog.refundable_orders if not o.refunded]
        if not candidates:
            return self._emit_order_lifecycle_step()
        order = self._rng.choice(candidates)
        order.refunded = True
        return [
            self._build_envelope(
                "payment_refunded",
                {
                    "order_id": order.order_id,
                    "payment_sequential": 1,
                    "payment_type": order.payment_type,
                    "refund_amount": f"{order.total_amount:.2f}",
                    "currency": "BRL",
                    "refunded_at": self._next_ts().isoformat().replace("+00:00", "Z"),
                    "refund_reason": "customer_return",
                    "refund_id": f"ref-{self._next_hex32()[:12]}",
                },
            )
        ]

    def _generate_next_batch(self) -> list[EventEnvelope]:
        flows = list(self.config.flow_weights.keys())
        weights = list(self.config.flow_weights.values())
        chosen = self._rng.choices(flows, weights=weights, k=1)[0]
        if chosen == "customer_journey":
            return self._emit_customer_journey()
        if chosen == "order_lifecycle":
            return self._emit_order_lifecycle_step()
        if chosen == "inventory_restock":
            return self._emit_inventory_restock()
        return self._emit_payment_refund()

    def run(
        self,
        on_event: Callable[[EventEnvelope], None] | None = None,
    ) -> SimulationSummary:
        """Run the simulation loop until duration_seconds or max_events or stop()."""
        type_counts: Counter[str] = Counter()
        topic_counts: Counter[str] = Counter()
        total = 0

        out_file = None
        if self.config.output_path is not None:
            self.config.output_path.parent.mkdir(parents=True, exist_ok=True)
            out_file = self.config.output_path.open("w", encoding="utf-8")

        t_start = time.monotonic()
        interval = 1.0 / self.config.events_per_second
        next_emit_at = t_start

        try:
            while not self._stop_event.is_set():
                if self.config.max_events is not None and total >= self.config.max_events:
                    break
                if (
                    self.config.duration_seconds > 0
                    and (time.monotonic() - t_start) >= self.config.duration_seconds
                ):
                    break

                batch = self._generate_next_batch()
                for event in batch:
                    if self._stop_event.is_set():
                        break
                    if self.config.max_events is not None and total >= self.config.max_events:
                        break
                    if (
                        self.config.duration_seconds > 0
                        and (time.monotonic() - t_start) >= self.config.duration_seconds
                    ):
                        break

                    now = time.monotonic()
                    if now < next_emit_at:
                        self._stop_event.wait(timeout=next_emit_at - now)
                        if self._stop_event.is_set():
                            break
                    next_emit_at = max(next_emit_at + interval, time.monotonic())

                    line = event.to_json()
                    if out_file is not None:
                        out_file.write(line + "\n")
                    if self.config.console_output:
                        print(line)
                    if on_event is not None:
                        on_event(event)

                    total += 1
                    type_counts[event.event_type] += 1
                    topic_counts[get_topic_for_event_type(event.event_type, event.event_version)] += 1
        finally:
            if out_file is not None:
                out_file.flush()
                out_file.close()

        elapsed = time.monotonic() - t_start
        return SimulationSummary(
            total_events=total,
            events_by_type=dict(sorted(type_counts.items())),
            events_by_topic=dict(sorted(topic_counts.items())),
            elapsed_seconds=elapsed,
            stopped_early=self._stop_event.is_set(),
            output_path=self.config.output_path,
        )
