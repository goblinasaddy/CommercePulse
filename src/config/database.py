"""Database and pipeline configuration loaded strictly from environment variables."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL, Engine

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class DatabaseConfig:
    """PostgreSQL connection settings resolved from environment variables."""

    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str = "olist"

    def sqlalchemy_url(self) -> URL:
        """Build a SQLAlchemy connection URL without interpolating raw secrets into strings."""
        return URL.create(
            drivername="postgresql+psycopg2",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
            database=self.database,
        )


@dataclass(frozen=True)
class PipelineConfig:
    """File-system and runtime execution parameters for CSV ingestion."""

    data_dir: Path
    ddl_dir: Path
    chunk_size: int = 10_000
    log_level: str = "INFO"


def _require_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(
            f"Missing required environment variable '{name}'. "
            "Configure it in your environment or .env file (see .env.example)."
        )
    return value


def _resolve_path(raw_path: str) -> Path:
    path = Path(raw_path)
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


def load_configs(env_file: Path | None = None) -> tuple[DatabaseConfig, PipelineConfig]:
    """Load database and pipeline settings from environment variables and optional .env file."""
    load_dotenv(dotenv_path=env_file or (PROJECT_ROOT / ".env"), override=False)

    port_raw = os.getenv("POSTGRES_PORT", "5432").strip()
    try:
        port = int(port_raw)
    except ValueError as exc:
        raise ValueError(f"POSTGRES_PORT must be an integer, got '{port_raw}'.") from exc

    chunk_raw = os.getenv("INGESTION_CHUNK_SIZE", "10000").strip()
    try:
        chunk_size = int(chunk_raw)
        if chunk_size <= 0:
            raise ValueError
    except ValueError as exc:
        raise ValueError(
            f"INGESTION_CHUNK_SIZE must be a positive integer, got '{chunk_raw}'."
        ) from exc

    db_config = DatabaseConfig(
        host=_require_env("POSTGRES_HOST"),
        port=port,
        database=_require_env("POSTGRES_DB"),
        user=_require_env("POSTGRES_USER"),
        password=_require_env("POSTGRES_PASSWORD"),
        schema=os.getenv("POSTGRES_SCHEMA", "olist").strip() or "olist",
    )

    pipeline_config = PipelineConfig(
        data_dir=_resolve_path(os.getenv("DATA_DIR", "data/raw/olist").strip()),
        ddl_dir=_resolve_path(os.getenv("DDL_DIR", "sql/ddl").strip()),
        chunk_size=chunk_size,
        log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper() or "INFO",
    )
    return db_config, pipeline_config


def create_db_engine(db_config: DatabaseConfig) -> Engine:
    """Create a SQLAlchemy Engine with pre-ping enabled for resilient connections."""
    return create_engine(
        db_config.sqlalchemy_url(),
        pool_pre_ping=True,
        future=True,
    )


def verify_connection(engine: Engine) -> None:
    """Verify PostgreSQL connectivity and log server version without exposing credentials."""
    with engine.connect() as conn:
        version = conn.execute(text("SELECT version()")).scalar_one()
        db_name = conn.execute(text("SELECT current_database()")).scalar_one()
    logger.info("Connected to PostgreSQL database '%s' (%s)", db_name, version.split(",")[0])


@dataclass(frozen=True)
class MinIOConfig:
    """MinIO (S3-compatible) object storage settings resolved from environment variables."""

    endpoint: str
    access_key: str
    secret_key: str
    bucket: str
    region: str = "us-east-1"


@dataclass(frozen=True)
class BatchPipelineConfig:
    """Runtime parameters for M2 incremental PostgreSQL -> MinIO Bronze pipeline."""

    lookback_days: int = 7
    max_retries: int = 3
    retry_delay_seconds: float = 2.0
    batch_size: int = 50_000
    metadata_ddl_path: Path = PROJECT_ROOT / "sql" / "ddl" / "04_pipeline_metadata.sql"
    log_level: str = "INFO"


def load_minio_config(env_file: Path | None = None) -> MinIOConfig:
    """Load MinIO S3-compatible object storage settings from environment variables."""
    load_dotenv(dotenv_path=env_file or (PROJECT_ROOT / ".env"), override=False)
    return MinIOConfig(
        endpoint=_require_env("MINIO_ENDPOINT"),
        access_key=_require_env("MINIO_ACCESS_KEY"),
        secret_key=_require_env("MINIO_SECRET_KEY"),
        bucket=os.getenv("MINIO_BUCKET", "commercepulse-bronze").strip() or "commercepulse-bronze",
        region=os.getenv("MINIO_REGION", "us-east-1").strip() or "us-east-1",
    )


def load_batch_configs(
    env_file: Path | None = None,
) -> tuple[DatabaseConfig, MinIOConfig, BatchPipelineConfig]:
    """Load PostgreSQL, MinIO, and M2 batch pipeline settings from environment variables."""
    db_config, pipeline_config = load_configs(env_file=env_file)
    minio_config = load_minio_config(env_file=env_file)

    lookback_days = int(os.getenv("PIPELINE_LOOKBACK_DAYS", "7").strip())
    max_retries = int(os.getenv("PIPELINE_MAX_RETRIES", "3").strip())
    retry_delay = float(os.getenv("PIPELINE_RETRY_DELAY_SECONDS", "2.0").strip())
    batch_size = int(os.getenv("PIPELINE_BATCH_SIZE", "50000").strip())

    if lookback_days < 0:
        raise ValueError("PIPELINE_LOOKBACK_DAYS must be >= 0.")
    if max_retries < 1:
        raise ValueError("PIPELINE_MAX_RETRIES must be >= 1.")
    if retry_delay < 0:
        raise ValueError("PIPELINE_RETRY_DELAY_SECONDS must be >= 0.")
    if batch_size <= 0:
        raise ValueError("PIPELINE_BATCH_SIZE must be > 0.")

    batch_config = BatchPipelineConfig(
        lookback_days=lookback_days,
        max_retries=max_retries,
        retry_delay_seconds=retry_delay,
        batch_size=batch_size,
        metadata_ddl_path=PROJECT_ROOT / "sql" / "ddl" / "04_pipeline_metadata.sql",
        log_level=pipeline_config.log_level,
    )
    return db_config, minio_config, batch_config
