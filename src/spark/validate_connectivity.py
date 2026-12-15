"""M4.1 Spark connectivity validation job against MinIO Bronze Parquet."""

from __future__ import annotations

import sys

import pyspark
from pyspark.sql import functions as F

from src.spark.config import load_spark_minio_config
from src.spark.session import build_spark_session


def main() -> int:
    config = load_spark_minio_config(app_name="commercepulse-m4-connectivity-check")
    spark = build_spark_session(config)
    try:
        print("=== SPARK INFRASTRUCTURE & MINIO S3A VALIDATION ===")
        print(f"Spark Version   : {spark.version}")
        print(f"PySpark Version : {pyspark.__version__}")
        print(f"MinIO Endpoint  : {config.minio_endpoint}")
        print(f"Target Bucket   : {config.minio_bucket}")

        # 1. Read M2 historical Bronze Parquet (olist.customers)
        customers_path = f"s3a://{config.minio_bucket}/bronze/olist/customers/"
        print(f"\nReading Bronze batch Parquet: {customers_path}")
        customers_df = spark.read.option("recursiveFileLookup", "true").parquet(customers_path)
        customers_count = customers_df.count()
        print(f"olist.customers row count: {customers_count:,}")
        customers_df.printSchema()

        print("Top 10 customer states:")
        customers_df.groupBy("state").count().orderBy(F.desc("count")).show(10, truncate=False)

        print("Sample olist.customers records:")
        customers_df.select(
            "customer_id",
            "customer_unique_id",
            "zip_code_prefix",
            "city",
            "state",
        ).show(5, truncate=False)

        # 2. Read M2 historical Bronze Parquet (olist.products)
        products_path = f"s3a://{config.minio_bucket}/bronze/olist/products/"
        print(f"Reading Bronze batch Parquet: {products_path}")
        products_df = spark.read.option("recursiveFileLookup", "true").parquet(products_path)
        products_count = products_df.count()
        print(f"olist.products row count: {products_count:,}")
        products_df.select("product_id", "category_name", "product_weight_g").show(5, truncate=False)

        if customers_count <= 0 or products_count <= 0:
            print("ERROR: Expected non-empty Bronze datasets.")
            return 1

        print("Spark-to-MinIO S3A validation PASSED.")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
