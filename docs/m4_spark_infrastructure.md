# CommercePulse — M4.1 Apache Spark Infrastructure

> **Docker Image:** `commercepulse-spark:3.5.4` (built from `apache/spark:3.5.4-python3` via [Dockerfile](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/docker/spark/Dockerfile))  
> **Compose Service:** `spark` (`commercepulse-spark`) in [docker-compose.yml](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/docker/docker-compose.yml)  
> **Spark Modules:** [config.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/config.py), [session.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/session.py), [validate_connectivity.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/validate_connectivity.py)

---

## 1. Architecture & Dependency Compatibility

Spark runs in **local mode (`local[*]`) inside Docker** rather than a multi-node Master/Worker cluster. This avoids Windows `winutils.exe` / Python 3.13 incompatibility while keeping memory footprint well within a 16 GB host.

| Component | Pinned Version | Notes |
| --- | --- | --- |
| Apache Spark | `3.5.4` | Official ASF `apache/spark:3.5.4-python3` (Java 17, Scala `2.12`, Python `3.8.10`) |
| PySpark | `3.5.4` | Bundled in container image |
| Hadoop AWS | `org.apache.hadoop:hadoop-aws:3.3.4` | Matches Spark 3.5.4's bundled Hadoop `3.3.4` (`hadoop-client-api-3.3.4.jar`) |
| AWS Java SDK Bundle | `com.amazonaws:aws-java-sdk-bundle:1.12.262` | Exact SDK version compiled against Hadoop `3.3.4` |
| Planned Delta Lake | `io.delta:delta-spark_2.12:3.3.0` | Compatible with Spark `3.5.x` + Scala `2.12` (not enabled yet in M4.1) |

`hadoop-aws-3.3.4.jar` and `aws-java-sdk-bundle-1.12.262.jar` are pre-installed in `/opt/spark/jars/` during image build so `spark-submit` runs offline without runtime Maven/Ivy downloads.

---

## 2. MinIO S3A Configuration & Environment Variables

Spark connects to MinIO over the internal Docker Compose network (`http://minio:9000`) using `S3AFileSystem` with path-style access:

| Variable | Default in Compose | Purpose |
| --- | --- | --- |
| `MINIO_ENDPOINT` | `http://minio:9000` | Internal Docker URL for MinIO S3 API. |
| `MINIO_ACCESS_KEY` | `minio_admin` (via `.env`) | S3A access key. |
| `MINIO_SECRET_KEY` | `minio_password` (via `.env`) | S3A secret key. |
| `MINIO_BUCKET` | `commercepulse-bronze` | Target Bronze bucket. |
| `SPARK_MASTER` | `local[*]` | Local multi-core execution. |
| `SPARK_DRIVER_MEMORY` | `2g` | JVM heap limit for Spark driver. |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | Reduced from default 200 for local 16 GB RAM efficiency. |

Key S3A properties set in [session.py](file:///c:/Users/Aditya%20Kumar%20Singh/OneDrive/Desktop/GitHub%20Projects/CommercePulse/src/spark/session.py):
- `spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem`
- `spark.hadoop.fs.s3a.path.style.access=true`
- `spark.hadoop.fs.s3a.connection.ssl.enabled=false` (for `http://`)
- `spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`

---

## 3. Resource Configuration (16 GB Host)

- Container `mem_limit: 4g` in `docker-compose.yml`.
- `SPARK_DRIVER_MEMORY=2g` and `SPARK_SHUFFLE_PARTITIONS=8`.
- No Spark UI ports (`4040`, `7077`, `8080`) are exposed on the host.

---

## 4. Executing Spark Jobs

```bash
# 1. Build and start the full stack (PostgreSQL, MinIO, Kafka, Spark)
docker compose -f docker/docker-compose.yml up -d --build --wait

# 2. Run the M4.1 MinIO Bronze connectivity validation job
docker exec commercepulse-spark /opt/spark/bin/spark-submit /opt/commercepulse/src/spark/validate_connectivity.py
```

---

## 5. Troubleshooting

- **`ClassNotFoundException: org.apache.hadoop.fs.s3a.S3AFileSystem`:** Rebuild the Spark image (`docker compose -f docker/docker-compose.yml build spark`) so `hadoop-aws-3.3.4.jar` and `aws-java-sdk-bundle-1.12.262.jar` are present in `/opt/spark/jars/`.
- **`UnknownHostException: minio` or `Connection refused`:** Ensure `commercepulse-minio` is running on the same Compose network (`docker_default`) and `MINIO_ENDPOINT=http://minio:9000`.
- **OOM in container:** Keep `SPARK_DRIVER_MEMORY=2g` inside `mem_limit: 4g` and `SPARK_SHUFFLE_PARTITIONS=8`.
- **`Illegal Parquet type: INT64 (TIMESTAMP(NANOS,true))`:** Pandas/PyArrow writes `datetime64[ns, UTC]` columns as nanosecond Parquet timestamps by default, which Spark 3.5.4 rejects on read (e.g. `olist/orders` and `streaming/*` when written without `coerce_timestamps="us"`). Datasets without nanosecond timestamps (`customers`, `products`) read directly; future M4.2 Silver ingestion should either configure M2/M3 `to_parquet(..., coerce_timestamps="us", allow_truncated_timestamps=True)` or normalize those Parquet files to microsecond timestamps.
