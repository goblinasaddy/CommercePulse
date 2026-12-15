"""MinIO Bronze micro-batch Parquet handler for the M3.6 streaming pipeline."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import timezone

import pandas as pd

from src.pipeline.minio_client import MinIOClient
from src.streaming.consumer import BatchHandleResult, ConsumedEvent

logger = logging.getLogger(__name__)


@dataclass
class BronzeSinkMetrics:
    """Tracks MinIO Bronze streaming persistence health and batch metrics."""

    minio_write_successes: int = 0
    minio_write_failures: int = 0
    batches_flushed: int = 0
    events_persisted: int = 0
    duplicates_dropped_in_batch: int = 0
    bytes_written: int = 0
    flush_durations_ms: list[float] = field(default_factory=list)

    @property
    def avg_flush_ms(self) -> float:
        return (sum(self.flush_durations_ms) / len(self.flush_durations_ms)) if self.flush_durations_ms else 0.0


def _topic_to_domain(topic: str) -> str:
    return topic.split(".", 1)[1] if "." in topic else topic


def build_deterministic_object_key(
    domain: str,
    records: list[ConsumedEvent],
) -> str:
    """Build a deterministic, collision-safe MinIO key partitioned by ingestion date/hour."""
    ref_ts = records[0].received_at.astimezone(timezone.utc)
    year = ref_ts.strftime("%Y")
    month = ref_ts.strftime("%m")
    day = ref_ts.strftime("%d")
    hour = ref_ts.strftime("%H")

    sorted_recs = sorted(records, key=lambda r: (r.partition, r.offset))
    first = sorted_recs[0]
    last = sorted_recs[-1]
    fingerprint_src = "|".join(
        f"{r.topic}:{r.partition}:{r.offset}:{r.envelope.event_id}"
        for r in sorted_recs
        if r.envelope is not None
    )
    digest = hashlib.sha256(fingerprint_src.encode("utf-8")).hexdigest()[:12]
    return (
        f"bronze/streaming/{domain}/year={year}/month={month}/day={day}/hour={hour}/"
        f"part-p{first.partition}-o{first.offset}-to-p{last.partition}-o{last.offset}-n{len(sorted_recs)}-{digest}.parquet"
    )


class MinIOBronzeEventHandler:
    """Persists validated Kafka micro-batches as Snappy Parquet in MinIO Bronze."""

    def __init__(self, minio_client: MinIOClient) -> None:
        self.minio_client = minio_client
        self.minio_client.ensure_bucket_exists()
        self.metrics = BronzeSinkMetrics()

    def handle_batch(self, records: list[ConsumedEvent]) -> BatchHandleResult:
        result = BatchHandleResult()
        if not records:
            return result

        grouped: dict[tuple[str, str], list[ConsumedEvent]] = defaultdict(list)
        for rec in records:
            if rec.envelope is None:
                reason = rec.validation_error or "Validation failed"
                result.failed.append((rec, reason))
                continue
            domain = _topic_to_domain(rec.topic)
            hour_bucket = rec.received_at.astimezone(timezone.utc).strftime("%Y-%m-%d-%H")
            grouped[(domain, hour_bucket)].append(rec)

        for (domain, _hour_bucket), group_recs in grouped.items():
            t0 = time.perf_counter()
            rows = []
            for rec in group_recs:
                assert rec.envelope is not None
                rows.append(
                    {
                        "event_id": str(rec.envelope.event_id),
                        "event_type": rec.envelope.event_type,
                        "event_version": rec.envelope.event_version,
                        "event_timestamp": rec.envelope.event_timestamp.astimezone(timezone.utc),
                        "producer": rec.envelope.producer,
                        "data": json.dumps(rec.envelope.data, separators=(",", ":"), sort_keys=True),
                        "_kafka_topic": rec.topic,
                        "_kafka_partition": int(rec.partition),
                        "_kafka_offset": int(rec.offset),
                        "_kafka_key": rec.key,
                        "_ingested_at": rec.received_at.astimezone(timezone.utc),
                    }
                )

            df = pd.DataFrame(rows)
            before_dedup = len(df)
            df = df.drop_duplicates(subset=["event_id"], keep="first").reset_index(drop=True)
            self.metrics.duplicates_dropped_in_batch += before_dedup - len(df)

            key = build_deterministic_object_key(domain, group_recs)
            try:
                nbytes = self.minio_client.write_parquet(key, df)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self.metrics.minio_write_successes += 1
                self.metrics.batches_flushed += 1
                self.metrics.events_persisted += len(df)
                self.metrics.bytes_written += nbytes
                self.metrics.flush_durations_ms.append(elapsed_ms)
                result.succeeded.extend(group_recs)
                logger.info(
                    "Persisted %d %s event(s) (%d bytes) to %s in %.1fms",
                    len(df),
                    domain,
                    nbytes,
                    key,
                    elapsed_ms,
                )
            except Exception as exc:
                self.metrics.minio_write_failures += 1
                err_msg = f"MinIO write failed for {key}: {exc}"
                logger.error(err_msg)
                for rec in group_recs:
                    result.failed.append((rec, err_msg))

        return result

    def on_rebalance_revoke(self) -> None:
        logger.info("Partition rebalance revoke notified to MinIOBronzeEventHandler")

    def close(self) -> None:
        logger.info(
            "MinIOBronzeEventHandler closing (persisted=%d, write_ok=%d, write_err=%d)",
            self.metrics.events_persisted,
            self.metrics.minio_write_successes,
            self.metrics.minio_write_failures,
        )
