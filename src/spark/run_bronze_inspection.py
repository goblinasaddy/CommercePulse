"""Runnable Spark job inspecting all 9 historical and 4 streaming Bronze datasets."""

from __future__ import annotations

import sys

from src.spark.bronze_reader import BronzeReader
from src.spark.config import load_spark_minio_config
from src.spark.inspection import inspect_dataframe, print_inspection_report
from src.spark.session import build_spark_session


def main() -> int:
    config = load_spark_minio_config(app_name="commercepulse-m4-bronze-inspection")
    spark = build_spark_session(config)
    try:
        reader = BronzeReader(spark, bucket=config.minio_bucket)

        print("=== HISTORICAL BATCH BRONZE DATASETS (9 OLIST TABLES) ===")
        batch_dfs = reader.read_batch_tables()
        for name, df in batch_dfs.items():
            report = inspect_dataframe(df, f"olist.{name}", sample_rows=2)
            print_inspection_report(report)

        print("\n=== STREAMING BRONZE DATASETS (4 EVENT DOMAINS) ===")
        stream_dfs = reader.read_streaming_domains(parse_payload=True)
        for domain, df in stream_dfs.items():
            report = inspect_dataframe(
                df,
                f"streaming.{domain}",
                sample_rows=2,
                id_col="event_id",
            )
            print_inspection_report(report)

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
