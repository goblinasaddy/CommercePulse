"""Tests for M4.6 Incremental Silver Processing."""

from __future__ import annotations

import os
import subprocess


def test_incremental_silver_processing_end_to_end() -> None:
    """Verify failure recovery, incremental file tracking, NO_OP reruns, idempotent backfill MERGE, and streaming deduplication."""
    env = os.environ.copy()
    env.setdefault("NO_PROXY", "localhost,127.0.0.1")

    proc = subprocess.run(
        [
            "docker",
            "exec",
            "commercepulse-spark",
            "/opt/spark/bin/spark-submit",
            "/opt/commercepulse/src/spark/run_incremental_m46_validation.py",
        ],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, f"M4.6 incremental validation failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "INCREMENTAL_M46_VALIDATION_PASSED" in proc.stdout
