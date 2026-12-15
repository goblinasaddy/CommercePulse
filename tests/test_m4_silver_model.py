"""Tests for M4.7 Silver Data Modeling and Integration."""

from __future__ import annotations

import os
import subprocess


def test_silver_data_modeling_end_to_end() -> None:
    """Verify Silver relationship audits, fan-out-free joins, and batch/streaming separation."""
    env = os.environ.copy()
    env.setdefault("NO_PROXY", "localhost,127.0.0.1")

    proc = subprocess.run(
        [
            "docker",
            "exec",
            "commercepulse-spark",
            "/opt/spark/bin/spark-submit",
            "/opt/commercepulse/src/spark/run_modeling_m47_validation.py",
        ],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, f"M4.7 modeling validation failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "MODELING_M47_VALIDATION_PASSED" in proc.stdout
