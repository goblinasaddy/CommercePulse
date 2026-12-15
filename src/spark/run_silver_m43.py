"""M4.3 runnable Silver Parquet pipeline transforming all 9 batch + 4 streaming datasets."""

from __future__ import annotations

import sys

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.session import build_spark_session
from src.spark.silver.batch_transforms import BATCH_TRANSFORMERS
from src.spark.silver.streaming_transforms import STREAMING_TRANSFORMERS
from src.spark.silver.writer import SilverParquetWriter


def main() -> int:
    config = load_spark_minio_config(app_name="commercepulse-m43-silver-parquet")
    spark = build_spark_session(config)
    try:
        reader = BronzeReader(spark, bucket=config.minio_bucket)
        writer = SilverParquetWriter(base_uri=f"s3a://{config.minio_bucket}")

        print("=== M4.3 SILVER BATCH TRANSFORMATIONS ===")
        for table_name, transform_fn in BATCH_TRANSFORMERS.items():
            bronze_df = reader.read_batch_table(table_name)
            silver_df = transform_fn(bronze_df)
            target = writer.write(silver_df, table_name, is_streaming=False)
            cnt = spark.read.parquet(target).count()
            print(f"[silver.{table_name}] written={cnt:,} -> {target}")

        print("\n=== M4.3 SILVER STREAMING TRANSFORMATIONS ===")
        for domain, transform_fn in STREAMING_TRANSFORMERS.items():
            bronze_df = reader.read_streaming_domain(domain)
            silver_df = transform_fn(bronze_df)
            target = writer.write(
                silver_df,
                domain,
                is_streaming=True,
                partition_by=("event_date",),
            )
            cnt = spark.read.parquet(target).count()
            print(f"[silver.streaming.{domain}] deduplicated_written={cnt:,} -> {target}")

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
