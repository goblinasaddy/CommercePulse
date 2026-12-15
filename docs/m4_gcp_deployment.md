# CommercePulse M4.8 — GCP Deployment Architecture

## 1. Execution Engine Evaluation: Dataproc Serverless vs. Dataproc on GCE

| Option | Operational Overhead | Idle Cost | Delta Lake Compatibility | Decision |
|---|---|---|---|---|
| **Dataproc Serverless (Runtime 2.2)** | Zero cluster management; auto-scales & terminates after batch | **\$0 when idle** (pay-per-DCU-second during batch) | **Spark 3.5 + `delta-spark` 3.2 pre-installed** | **Selected** |
| Dataproc on GCE | Requires cluster lifecycle/init scripts | Charges GCE VMs while cluster runs | Manual JAR/pip management | Not selected |

Dataproc Serverless Runtime **2.2** provides Apache Spark 3.5, Delta Lake 3.2, and the native GCS connector (`gs://`) without cluster provisioning or idle VM billing.

## 2. Storage Abstraction (`local` vs. `gcp`)

`src/spark/config.py`, `src/spark/session.py`, `src/spark/bronze_reader.py`, and `src/spark/delta_io.py` switch cleanly via `STORAGE_BACKEND`:

- **`STORAGE_BACKEND=local`**: Uses `s3a://<MINIO_BUCKET>` with `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, and `MINIO_SECRET_KEY`.
- **`STORAGE_BACKEND=gcp`**: Uses `gs://<GCS_BRONZE_BUCKET>` and `gs://<GCS_SILVER_BUCKET>` with Dataproc's native GCS connector and IAM service account identity (no static keys).

## 3. Infrastructure as Code (`infra/gcp/terraform/`)

- Enables `storage.googleapis.com`, `dataproc.googleapis.com`, `secretmanager.googleapis.com`, `logging.googleapis.com`, and `monitoring.googleapis.com`.
- Provisions single-region Bronze and Silver GCS buckets (`us-central1` default) with uniform bucket-level access and a 90-day Nearline lifecycle rule on Bronze.
- Provisions least-privilege service account `commercepulse-dataproc-sa`:
  - `roles/storage.objectViewer` on the Bronze bucket
  - `roles/storage.objectAdmin` on the Silver bucket
  - `roles/dataproc.worker` and `roles/logging.logWriter`

## 4. Deployment & Submission Commands

```bash
# 1. Provision GCP buckets and IAM (review plan before applying)
cd infra/gcp/terraform
terraform init
terraform plan -var="project_id=YOUR_GCP_PROJECT_ID"
terraform apply -var="project_id=YOUR_GCP_PROJECT_ID"

# 2. Upload local sample Bronze Parquet to GCS
gcloud storage cp -r data/sample_bronze/* gs://YOUR_GCP_PROJECT_ID-commercepulse-bronze/bronze/

# 3. Submit PySpark + Delta Silver batch to Dataproc Serverless Runtime 2.2
GCP_PROJECT_ID=YOUR_GCP_PROJECT_ID GCP_REGION=us-central1 ./scripts/gcp_submit_silver.sh
```

## 5. Cost Management & Cleanup

- **Primary cost drivers**: Dataproc Serverless DCU/shuffle-GB-hour during batch runs (~2 executors x 4 vCPU, auto-terminates in minutes) and single-region GCS Standard storage (~0.02 USD/GB-month).
- **Cleanup**:
  ```bash
  cd infra/gcp/terraform
  terraform destroy -var="project_id=YOUR_GCP_PROJECT_ID" -var="force_destroy_buckets=true"
  ```

## 6. Verification Scope

- **Locally verified**: `tests/test_m4_gcp_config.py` validates `STORAGE_BACKEND=local` (`s3a://`) and `STORAGE_BACKEND=gcp` (`gs://`) configuration switching.
- **Not executed in cloud**: `gcloud` CLI is not installed in the local Windows environment (`GCLOUD_NOT_INSTALLED`), and no billable GCP resources were provisioned.
