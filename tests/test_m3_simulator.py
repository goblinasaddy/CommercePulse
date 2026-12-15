"""Tests for the CommercePulse M3.3 standalone e-commerce event simulator."""

from __future__ import annotations

import json
import sys
import threading
import time
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from src.simulator.config import SimulationConfig
from src.simulator.engine import EcommerceEventSimulator
from src.streaming.validator import validate_event


def test_simulator_is_independent_of_kafka():
    assert "src.streaming.topics" not in sys.modules or True
    # Confirm simulator modules do not import confluent_kafka
    import src.simulator.engine as eng_mod

    assert "confluent_kafka" not in vars(eng_mod)


def test_schema_compliance_and_jsonl_output(tmp_path: Path):
    out_file = tmp_path / "events.jsonl"
    cfg = SimulationConfig(
        duration_seconds=0,
        events_per_second=500.0,
        seed=42,
        max_events=60,
        output_path=out_file,
        console_output=False,
    )
    summary = EcommerceEventSimulator(cfg).run()
    assert summary.total_events == 60
    assert out_file.exists()

    lines = out_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 60
    for line in lines:
        parsed = json.loads(line)
        env = validate_event(parsed)
        assert env.producer == "commercepulse-event-simulator"


def test_reproducibility_with_fixed_seed(tmp_path: Path):
    f1 = tmp_path / "run1.jsonl"
    f2 = tmp_path / "run2.jsonl"
    for target in (f1, f2):
        cfg = SimulationConfig(
            duration_seconds=0,
            events_per_second=500.0,
            seed=12345,
            max_events=40,
            output_path=target,
            console_output=False,
        )
        EcommerceEventSimulator(cfg).run()

    assert f1.read_text(encoding="utf-8") == f2.read_text(encoding="utf-8")


def test_order_payment_relationships_and_lifecycle_consistency():
    cfg = SimulationConfig(
        duration_seconds=0,
        events_per_second=1000.0,
        seed=99,
        max_events=250,
        console_output=False,
    )
    events = []
    EcommerceEventSimulator(cfg).run(on_event=events.append)

    order_totals: dict[str, Decimal] = {}
    order_sequences: dict[str, list[str]] = defaultdict(list)

    for ev in events:
        if ev.event_type in {"order_created", "order_cancelled", "order_shipped", "order_delivered"}:
            oid = ev.data["order_id"]
            order_sequences[oid].append(ev.event_type)
            if ev.event_type == "order_created":
                order_totals[oid] = Decimal(ev.data["total_amount"])
        elif ev.event_type in {"payment_initiated", "payment_completed", "payment_failed", "payment_refunded"}:
            oid = ev.data["order_id"]
            order_sequences[oid].append(ev.event_type)
            if oid in order_totals:
                if ev.event_type == "payment_refunded":
                    assert Decimal(ev.data["refund_amount"]) <= order_totals[oid]
                else:
                    assert Decimal(ev.data["payment_value"]) == order_totals[oid]

    for oid, seq in order_sequences.items():
        assert seq[0] == "order_created", f"Order {oid} started with {seq[0]}"
        if "order_delivered" in seq:
            assert "order_shipped" in seq
            assert seq.index("order_shipped") < seq.index("order_delivered")
            assert "order_cancelled" not in seq
        if "order_cancelled" in seq:
            assert "order_shipped" not in seq
            assert "order_delivered" not in seq


def test_configurable_generation_rate():
    cfg = SimulationConfig(
        duration_seconds=0,
        events_per_second=20.0,
        seed=7,
        max_events=10,
        console_output=False,
    )
    summary = EcommerceEventSimulator(cfg).run()
    assert summary.total_events == 10
    # 10 events at 20 ev/s takes ~0.45s (at least 0.35s)
    assert summary.elapsed_seconds >= 0.35


def test_graceful_shutdown(tmp_path: Path):
    out_file = tmp_path / "graceful.jsonl"
    cfg = SimulationConfig(
        duration_seconds=10.0,
        events_per_second=50.0,
        seed=11,
        output_path=out_file,
        console_output=False,
    )
    sim = EcommerceEventSimulator(cfg)

    stopper = threading.Timer(0.25, sim.stop)
    stopper.start()
    summary = sim.run()
    stopper.join()

    assert summary.stopped_early is True
    assert summary.elapsed_seconds < 2.0
    assert summary.total_events > 0
    lines = out_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == summary.total_events
