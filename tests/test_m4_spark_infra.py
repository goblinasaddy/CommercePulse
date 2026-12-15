"""Unit and live-container integration tests for M4.1 Spark infrastructure."""

from __future__ import annotations

import subprocess

import pytest

from src.spark.config import load_spark_minio_config


def test_spark_minio_config_requires_credentials(monkeypatch):
    monkeypatch.delenv("MINIO_ENDPOINT", raising=False)
    monkeypatch.delenv("MINIO_ACCESS_KEY", raising=False)
    monkeypatch.delenv("MINIO_SECRET_KEY", raising=False)
    with pytest.raises(ValueError, match="MINIO_ENDPOINT"):
        load_spark_minio_config()


def test_spark_minio_config_parses_env_and_ssl(monkeypatch):
    monkeypatch.setenv("MINIO_ENDPOINT", "https://minio.internal:9000")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "test_key")
    monkeypatch.setenv("MINIO_SECRET_KEY", "test_secret")
    monkeypatch.setenv("MINIO_BUCKET", "commercepulse-bronze")
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "2g")
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "8")

    cfg = load_spark_minio_config(app_name="test-app")
    assert cfg.app_name == "test-app"
    assert cfg.ssl_enabled is True
    assert cfg.driver_memory == "2g"
    assert cfg.shuffle_partitions == 8


def _spark_container_running() -> bool:
    try:
        out = subprocess.check_output(
            ["docker", "ps", "--filter", "name=commercepulse-spark", "--format", "{{.Names}}"],
            text=True,
            timeout=5,
        )
        return "commercepulse-spark" in out
    except Exception:
        return False


@pytest.mark.skipif(
    not _spark_container_running(),
    reason="commercepulse-spark Docker container is not running",
)
def test_live_spark_connects_to_minio_and_reads_bronze():
    proc = subprocess.run(
        [
            "docker",
            "exec",
            "commercepulse-spark",
            "/opt/spark/bin/spark-submit",
            "/opt/commercepulse/src/spark/validate_connectivity.py",
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, f"Spark validation failed:\n{proc.stderr}\n{proc.stdout}"
    assert "Spark Version   : 3.5.4" in proc.stdout
    assert "olist.customers row count: 99,441" in proc.stdout
    assert "olist.products row count: 32,951" in proc.stdout
    assert "Spark-to-MinIO S3A validation PASSED." in proc.stdout
