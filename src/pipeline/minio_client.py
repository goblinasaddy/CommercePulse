"""S3-compatible MinIO client wrapper with automatic bucket creation and retries."""

from __future__ import annotations

import io
import logging

import boto3
import pandas as pd
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError

from src.config.database import MinIOConfig
from src.pipeline.retry import execute_with_retry

logger = logging.getLogger(__name__)


class MinIOClient:
    """Manages Parquet reads/writes and bucket lifecycle in MinIO."""

    def __init__(
        self,
        config: MinIOConfig,
        *,
        max_retries: int = 3,
        retry_delay_seconds: float = 2.0,
    ) -> None:
        self.config = config
        self.max_retries = max_retries
        self.retry_delay_seconds = retry_delay_seconds
        self._client = boto3.client(
            "s3",
            endpoint_url=config.endpoint,
            aws_access_key_id=config.access_key,
            aws_secret_access_key=config.secret_key,
            region_name=config.region,
            config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    def ensure_bucket_exists(self) -> None:
        """Create the configured Bronze bucket if it does not already exist."""
        def _check_or_create() -> None:
            try:
                self._client.head_bucket(Bucket=self.config.bucket)
            except ClientError as exc:
                code = str(exc.response.get("Error", {}).get("Code", ""))
                status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
                if code in {"404", "NoSuchBucket"} or status == 404:
                    logger.info("Creating MinIO bucket '%s'", self.config.bucket)
                    self._client.create_bucket(Bucket=self.config.bucket)
                else:
                    raise

        execute_with_retry(
            _check_or_create,
            operation_name=f"ensure_bucket({self.config.bucket})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def read_parquet_if_exists(self, key: str) -> pd.DataFrame | None:
        """Read an existing Parquet object from MinIO, returning None if the key does not exist."""
        def _get() -> pd.DataFrame | None:
            try:
                resp = self._client.get_object(Bucket=self.config.bucket, Key=key)
                data = resp["Body"].read()
                return pd.read_parquet(io.BytesIO(data))
            except ClientError as exc:
                code = str(exc.response.get("Error", {}).get("Code", ""))
                status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
                if code in {"NoSuchKey", "404"} or status == 404:
                    return None
                raise

        return execute_with_retry(
            _get,
            operation_name=f"read_parquet({key})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )

    def write_parquet(self, key: str, df: pd.DataFrame) -> int:
        """Serialize a DataFrame to Parquet in memory and upload to MinIO. Returns byte size."""
        buffer = io.BytesIO()
        df.to_parquet(buffer, engine="pyarrow", index=False, compression="snappy")
        payload = buffer.getvalue()

        def _put() -> None:
            self._client.put_object(
                Bucket=self.config.bucket,
                Key=key,
                Body=payload,
                ContentType="application/octet-stream",
            )

        execute_with_retry(
            _put,
            operation_name=f"write_parquet({key})",
            max_retries=self.max_retries,
            base_delay_seconds=self.retry_delay_seconds,
        )
        return len(payload)

    def list_keys(self, prefix: str) -> list[str]:
        """List all object keys under `prefix`."""
        keys: list[str] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.config.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        return keys
