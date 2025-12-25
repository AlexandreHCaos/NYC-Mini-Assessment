terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.project_id
  # You can also set region/zone here if needed, but for GCS only project is fine.
}

resource "google_storage_bucket" "nyc_taxi" {
  name          = var.bucket_name
  location      = var.location
  force_destroy = true

  uniform_bucket_level_access = true

  versioning {
    enabled = false
  }

  # Optional: auto-delete old test objects (skip this in prod)
  lifecycle_rule {
    action {
      type = "Delete"
    }
    condition {
      age = 365
    }
  }
}

resource "google_service_account" "nyc_taxi_sa" {
  account_id   = var.service_account_name
  display_name = "NYC Taxi pipeline service account"
}

# Give SA permission to read/write objects in this bucket
resource "google_storage_bucket_iam_member" "nyc_taxi_sa_objectadmin" {
  bucket = google_storage_bucket.nyc_taxi.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.nyc_taxi_sa.email}"
}
