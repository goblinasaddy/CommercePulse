"""Tests for M4.4 Delta Lake integration on MinIO via PySpark."""

from __future__ import annotations

import os
import subprocess

import pytest


def _spark_exec(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "docker",
            "exec",
            "commercepulse-spark",
            "/opt/spark/bin/spark-submit",
            "-c",
            "spark.driver.memory=1536m",
            "/opt/commercepulse/src/spark/run_delta_m44_validation.py",
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def test_delta_lake_end_to_end_validation() -> None:
    """Verify Delta creation, append, read, history, time travel, schema enforcement/evolution, overwrite guard, and failed-write atomicity."""
    env = os.environ.copy()
    env.setdefault("NO_PROXY", "localhost,127.0.0.1")

    proc = subprocess.run(
        [
            "docker",
            "exec",
            "commercepulse-spark",
            "/opt/spark/bin/spark-submit",
            "/opt/commercepulse/src/spark/run_delta_m44_validation.py",
        ],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    assert proc.returncode == 0, f"Delta validation failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "DELTA_M44_VALIDATION_PASSED" in proc.stdout
