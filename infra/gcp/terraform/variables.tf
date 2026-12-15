variable "project_id" {
  description = "GCP Project ID for CommercePulse."
  type        = string
}

variable "region" {
  description = "Single-region deployment for cost-conscious GCS and Dataproc Serverless."
  type        = string
  default     = "us-central1"
}

variable "force_destroy_buckets" {
  description = "Allow terraform destroy to remove non-empty dev buckets."
  type        = bool
  default     = false
}
