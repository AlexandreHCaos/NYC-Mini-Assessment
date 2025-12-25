variable "project_id" {
  description = "GCP project id"
  type        = string
}

variable "location" {
  description = "GCS bucket location (region or multi-region)"
  type        = string
  default     = "US"
}

variable "bucket_name" {
  description = "Name of the GCS bucket for NYC Taxi data"
  type        = string
}

variable "service_account_name" {
  description = "Service account id (short name, not full email)"
  type        = string
  default     = "nyc-taxi-sa"
}
