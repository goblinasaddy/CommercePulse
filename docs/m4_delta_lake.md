# CommercePulse M4.4 — Delta Lake Integration

## 1. Compatibility Matrix

| Component | Version | Notes |
|---|---:|---|
| Apache Spark | `3.5.4` | Base container `apache/spark:3.5.4-python3`, Scala 2.12 |
| Delta Lake (`delta-spark`) | `3.3.0` | `delta-spark_2.12-3.3.0.jar` + `delta-storage-3.3.0.jar` |
| Hadoop AWS | `3.3.4` | `hadoop-aws-3.3.4.jar` |
| AWS Java SDK Bundle | `1.12.262` | `aws-java-sdk-bundle-1.12.262.jar` |

## 2. Spark Session Configuration

`src/spark/session.py` enables Delta Lake extensions when `enable_delta=True` (the default):

- `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension`
- `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`
- `spark.databricks.delta.retentionDurationCheck.enabled=false` (local dev convenience)

## 3. Reusable Delta I/O (`src/spark/delta_io.py`)

`DeltaStorageClient` wraps Delta Lake operations over any Hadoop-compatible base URI (`s3a://<bucket>` for MinIO or `gs://<bucket>` for GCS):

- **`write(...)`**:
  - Enforces schema by default (`merge_schema=False`).
  - Supports controlled schema evolution (`merge_schema=True`).
  - Protects against accidental full table replacement (`allow_full_overwrite=False` raises `ValueError` unless `replace_where` is supplied or explicitly allowed).
- **`merge(...)`**:
  - Performs ACID upserts (`WHEN MATCHED THEN UPDATE SET *` / `WHEN NOT MATCHED THEN INSERT *`) on composite merge keys.
  - Automatically creates the Delta table if it does not yet exist.
- **`read(path, version=..., timestamp=...)`**:
  - Supports current reads and Delta time travel (`versionAsOf` / `timestampAsOf`).
- **`history(path, limit=20)`**:
  - Returns `DeltaTable.forPath(spark, path).history(limit)` for auditability.

## 4. Verification

Verified via `tests/test_m4_delta_lake.py` executing `src/spark/run_delta_m44_validation.py` on live MinIO Bronze `customers` data:

1. Table creation at version 0 (100 rows).
2. Append at version 1 (150 rows).
3. Table history inspection (versions 0 and 1).
4. Time travel back to `version=0` (100 rows).
5. Full-overwrite guard (`allow_full_overwrite=False` raises `ValueError`).
6. Schema enforcement (rejects unexpected column when `merge_schema=False`).
7. Controlled schema evolution (`merge_schema=True` succeeds, 200 rows).
8. Failed-write atomicity (mid-task UDF exception leaves table uncorrupted at 200 rows).
