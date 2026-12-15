output "bronze_bucket_url" {
  value = google_storage_bucket.bronze.url
}

output "silver_bucket_url" {
  value = google_storage_bucket.silver.url
}

output "dataproc_service_account_email" {
  value = google_service_account.dataproc_runner.email
}
