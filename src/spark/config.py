"""Environment-driven Spark and S3A/MinIO or GCS storage configuration (Python 3.8+ compatible)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _require_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(
            f"Missing required environment variable '{name}' for Spark storage connectivity."
        )
    return value


@dataclass(frozen=True)
class SparkMinIOConfig:
    """Configuration for Spark execution across local MinIO (S3A) and GCP (GCS)."""

    app_name: str
    master: str
    driver_memory: str
    shuffle_partitions: int
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    storage_backend: str = "local"  # "local" | "gcp"
    bronze_bucket: str = ""
    silver_bucket: str = ""

    def __post_init__(self) -> None:
        if not self.bronze_bucket:
            object.__setattr__(self, "bronze_bucket", self.minio_bucket)
        if not self.silver_bucket:
            object.__setattr__(self, "silver_bucket", self.minio_bucket)

    @property
    def storage_scheme(self) -> str:
        return "gs" if self.storage_backend == "gcp" else "s3a"

    @property
    def bronze_base_uri(self) -> str:
        return f"{self.storage_scheme}://{self.bronze_bucket}"

    @property
    def silver_base_uri(self) -> str:
        return f"{self.storage_scheme}://{self.silver_bucket}"

    @property
    def ssl_enabled(self) -> bool:
        return self.minio_endpoint.lower().startswith("https://")


def load_spark_minio_config(app_name: str | None = None) -> SparkMinIOConfig:
    """Load Spark + storage (MinIO S3A or GCP GCS) settings from environment variables."""
    resolved_app = (
        app_name
        or os.getenv("SPARK_APP_NAME", "commercepulse-spark").strip()
        or "commercepulse-spark"
    )
    storage_backend = os.getenv("STORAGE_BACKEND", "local").strip().lower() or "local"
    if storage_backend not in {"local", "gcp"}:
        raise ValueError(f"Unsupported STORAGE_BACKEND '{storage_backend}'. Expected 'local' or 'gcp'.")

    master = os.getenv("SPARK_MASTER", "local[*]").strip() or "local[*]"
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "2g").strip() or "2g"
    shuffle_partitions = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8").strip())
    if shuffle_partitions <= 0:
        raise ValueError("SPARK_SHUFFLE_PARTITIONS must be > 0.")

    if storage_backend == "gcp":
        bronze_bucket = _require_env("GCS_BRONZE_BUCKET")
        silver_bucket = os.getenv("GCS_SILVER_BUCKET", bronze_bucket).strip() or bronze_bucket
        return SparkMinIOConfig(
            app_name=resolved_app,
            master=master,
            driver_memory=driver_memory,
            shuffle_partitions=shuffle_partitions,
            minio_endpoint="",
            minio_access_key="",
            minio_secret_key="",
            minio_bucket=bronze_bucket,
            storage_backend="gcp",
            bronze_bucket=bronze_bucket,
            silver_bucket=silver_bucket,
        )

    minio_bucket = os.getenv("MINIO_BUCKET", "commercepulse-bronze").strip() or "commercepulse-bronze"
    return SparkMinIOConfig(
        app_name=resolved_app,
        master=master,
        driver_memory=driver_memory,
        shuffle_partitions=shuffle_partitions,
        minio_endpoint=_require_env("MINIO_ENDPOINT"),
        minio_access_key=_require_env("MINIO_ACCESS_KEY"),
        minio_secret_key=_require_env("MINIO_SECRET_KEY"),
        minio_bucket=minio_bucket,
        storage_backend="local",
        bronze_bucket=minio_bucket,
        silver_bucket=os.getenv("SILVER_BUCKET", minio_bucket).strip() or minio_bucket,
    )
