#!/usr/bin/env bash
set -euo pipefail

# Cost-conscious Dataproc Serverless (Runtime 2.2: Spark 3.5 + Delta Lake 3.2) submission script.
# Usage:
#   GCP_PROJECT_ID=my-proj GCP_REGION=us-central1 ./scripts/gcp_submit_silver.sh

PROJECT_ID="${GCP_PROJECT_ID:?Set GCP_PROJECT_ID}"
REGION="${GCP_REGION:-us-central1}"
BRONZE_BUCKET="${GCS_BRONZE_BUCKET:-${PROJECT_ID}-commercepulse-bronze}"
SILVER_BUCKET="${GCS_SILVER_BUCKET:-${PROJECT_ID}-commercepulse-silver}"
SERVICE_ACCOUNT="${DATAPROC_SA:-commercepulse-dataproc-sa@${PROJECT_ID}.iam.gserviceaccount.com}"
BATCH_ID="commercepulse-silver-$(date -u +%Y%m%d-%H%M%S)"

# Package src/ modules for Dataproc Serverless
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "${BUILD_DIR}"' EXIT
zip -qr "${BUILD_DIR}/commercepulse_src.zip" src/

gcloud dataproc batches submit pyspark src/spark/run_silver_pipeline.py \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --batch="${BATCH_ID}" \
  --version="2.2" \
  --service-account="${SERVICE_ACCOUNT}" \
  --py-files="${BUILD_DIR}/commercepulse_src.zip" \
  --properties="spark.executor.instances=2,spark.executor.cores=4,spark.driver.cores=4,spark.sql.shuffle.partitions=8,spark.dataproc.driver.env.STORAGE_BACKEND=gcp,spark.dataproc.driver.env.GCS_BRONZE_BUCKET=${BRONZE_BUCKET},spark.dataproc.driver.env.GCS_SILVER_BUCKET=${SILVER_BUCKET}" \
  -- --mode=incremental
