resource "google_storage_bucket" "compute_logs" {
  name     = "${var.project_id}-${var.name_prefix}-compute-logs"
  location = var.region

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy_buckets

  # Soft delete keeps deleted objects (and bills them) for 7 days by default.
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = var.compute_log_retention_days
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}

resource "google_storage_bucket" "io" {
  name     = "${var.project_id}-${var.name_prefix}-io"
  location = var.region

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy_buckets

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = var.io_retention_days
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}

# --- Bucket-scoped IAM ------------------------------------------------------
# The webserver only reads compute logs (to show them in the UI).
resource "google_storage_bucket_iam_member" "web_reads_compute_logs" {
  bucket = google_storage_bucket.compute_logs.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.web.email}"
}

# Run workers upload compute logs and read/write IO manager outputs.
resource "google_storage_bucket_iam_member" "run_writes_compute_logs" {
  bucket = google_storage_bucket.compute_logs.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.run.email}"
}

resource "google_storage_bucket_iam_member" "run_uses_io" {
  bucket = google_storage_bucket.io.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.run.email}"
}

# GCSComputeLogManager calls bucket.exists() on startup, which needs
# storage.buckets.get (not part of objectViewer/objectAdmin).
# legacyBucketReader = storage.buckets.get + storage.objects.list, bucket-scoped.
locals {
  bucket_readers = {
    web_compute_logs = { bucket = google_storage_bucket.compute_logs.name, member = google_service_account.web.email }
    run_compute_logs = { bucket = google_storage_bucket.compute_logs.name, member = google_service_account.run.email }
    run_io           = { bucket = google_storage_bucket.io.name, member = google_service_account.run.email }
  }
}

resource "google_storage_bucket_iam_member" "bucket_metadata_read" {
  for_each = local.bucket_readers

  bucket = each.value.bucket
  role   = "roles/storage.legacyBucketReader"
  member = "serviceAccount:${each.value.member}"
}
