"""Unit tests for M4.8 local vs GCP storage configuration abstraction."""

from __future__ import annotations

import pytest

from src.spark.config import load_spark_minio_config


def test_local_storage_backend_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("MINIO_ENDPOINT", "http://minio:9000")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "minio_admin")
    monkeypatch.setenv("MINIO_SECRET_KEY", "minio_password")
    monkeypatch.setenv("MINIO_BUCKET", "commercepulse-bronze")

    cfg = load_spark_minio_config("test-local")
    assert cfg.storage_backend == "local"
    assert cfg.storage_scheme == "s3a"
    assert cfg.bronze_base_uri == "s3a://commercepulse-bronze"
    assert cfg.silver_base_uri == "s3a://commercepulse-bronze"


def test_gcp_storage_backend_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STORAGE_BACKEND", "gcp")
    monkeypatch.delenv("MINIO_ENDPOINT", raising=False)
    monkeypatch.delenv("MINIO_ACCESS_KEY", raising=False)
    monkeypatch.delenv("MINIO_SECRET_KEY", raising=False)
    monkeypatch.setenv("GCS_BRONZE_BUCKET", "my-proj-commercepulse-bronze")
    monkeypatch.setenv("GCS_SILVER_BUCKET", "my-proj-commercepulse-silver")

    cfg = load_spark_minio_config("test-gcp")
    assert cfg.storage_backend == "gcp"
    assert cfg.storage_scheme == "gs"
    assert cfg.bronze_base_uri == "gs://my-proj-commercepulse-bronze"
    assert cfg.silver_base_uri == "gs://my-proj-commercepulse-silver"
