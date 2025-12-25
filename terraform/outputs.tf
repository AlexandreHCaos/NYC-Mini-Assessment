output "bucket_name" {
  description = "Created GCS bucket name"
  value       = google_storage_bucket.nyc_taxi.name
}

output "service_account_email" {
  description = "Service account email for the pipeline"
  value       = google_service_account.nyc_taxi_sa.email
}
