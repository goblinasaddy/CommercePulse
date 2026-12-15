terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.40"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  required_apis = [
    "storage.googleapis.com",
    "dataproc.googleapis.com",
    "secretmanager.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
  ]
}

resource "google_project_service" "enabled_apis" {
  for_each           = toset(local.required_apis)
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "bronze" {
  name                        = "${var.project_id}-commercepulse-bronze"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = var.force_destroy_buckets

  lifecycle_rule {
    condition {
      age = 90
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  depends_on = [google_project_service.enabled_apis]
}

resource "google_storage_bucket" "silver" {
  name                        = "${var.project_id}-commercepulse-silver"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = var.force_destroy_buckets

  versioning {
    enabled = false
  }

  depends_on = [google_project_service.enabled_apis]
}

resource "google_service_account" "dataproc_runner" {
  account_id   = "commercepulse-dataproc-sa"
  display_name = "CommercePulse Dataproc Serverless Runner"
}

resource "google_storage_bucket_iam_member" "bronze_reader" {
  bucket = google_storage_bucket.bronze.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.dataproc_runner.email}"
}

resource "google_storage_bucket_iam_member" "silver_writer" {
  bucket = google_storage_bucket.silver.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.dataproc_runner.email}"
}

resource "google_project_iam_member" "dataproc_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.dataproc_runner.email}"
}

resource "google_project_iam_member" "log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.dataproc_runner.email}"
}
