"""Configurable retry helper for transient database and object-storage errors."""

from __future__ import annotations

import logging
import time
from typing import Callable, TypeVar

from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy.exc import OperationalError, TimeoutError as SQLATimeoutError

logger = logging.getLogger(__name__)

T = TypeVar("T")

DEFAULT_TRANSIENT_EXCEPTIONS: tuple[type[BaseException], ...] = (
    OperationalError,
    SQLATimeoutError,
    BotoCoreError,
    ClientError,
    ConnectionError,
    TimeoutError,
)


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, ClientError):
        code = str(exc.response.get("Error", {}).get("Code", ""))
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        # Do not retry client 4xx errors such as AccessDenied or NoSuchBucket
        if 400 <= int(status or 0) < 500 and code not in {"RequestTimeout", "SlowDown", "Throttling"}:
            return False
    return True


def execute_with_retry(
    operation: Callable[[], T],
    *,
    operation_name: str,
    max_retries: int = 3,
    base_delay_seconds: float = 2.0,
    retryable_exceptions: tuple[type[BaseException], ...] = DEFAULT_TRANSIENT_EXCEPTIONS,
) -> T:
    """Execute `operation` with exponential backoff on transient failures."""
    last_exc: BaseException | None = None
    for attempt in range(1, max_retries + 1):
        try:
            return operation()
        except retryable_exceptions as exc:
            last_exc = exc
            if not _is_retryable(exc) or attempt == max_retries:
                logger.error(
                    "Operation '%s' failed on attempt %d/%d: %s",
                    operation_name,
                    attempt,
                    max_retries,
                    exc,
                )
                raise
            sleep_for = base_delay_seconds * (2 ** (attempt - 1))
            logger.warning(
                "Transient error in '%s' (attempt %d/%d): %s. Retrying in %.2fs...",
                operation_name,
                attempt,
                max_retries,
                exc,
                sleep_for,
            )
            if sleep_for > 0:
                time.sleep(sleep_for)

    assert last_exc is not None
    raise last_exc
