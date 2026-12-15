"""Tests for M4.5 Data Quality Framework."""

from __future__ import annotations

import os
import subprocess


def test_data_quality_framework_end_to_end() -> None:
    """Verify schema, completeness, uniqueness, validity, referential integrity, and Delta quarantine."""
    env = os.environ.copy()
    env.setdefault("NO_PROXY", "localhost,127.0.0.1")

    proc = subprocess.run(
        [
            "docker",
            "exec",
            "commercepulse-spark",
            "/opt/spark/bin/spark-submit",
            "/opt/commercepulse/src/spark/run_quality_m45_validation.py",
        ],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, f"M4.5 DQ validation failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "DQ_M45_VALIDATION_PASSED" in proc.stdout
