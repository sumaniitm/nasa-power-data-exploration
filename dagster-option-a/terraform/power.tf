# NASA POWER -> India temperature & precipitation pipeline (Dagster code location `power`).
# See "06 - NASA POWER India Pipeline Design" in the notes.

# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------
# India-only Parquet, one file per month (2010 -> today). Small; no expiry.
resource "google_storage_bucket" "power_curated" {
  name     = "${var.project_id}-${var.name_prefix}-power-curated"
  location = var.region

  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy_buckets

  soft_delete_policy {
    retention_duration_seconds = 0
  }

  # Local development writes under dev/; clean it up automatically.
  lifecycle_rule {
    condition {
      age            = 14
      matches_prefix = ["dev/"]
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}

# Raw global NetCDF, rolling window only. The asset sets each object's
# Custom-Time to the data date, so deletion follows the data date, not upload time.
resource "google_storage_bucket" "power_raw" {
  name     = "${var.project_id}-${var.name_prefix}-power-raw"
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
      days_since_custom_time = var.power_raw_retention_days
    }
    action {
      type = "Delete"
    }
  }

  # Safety net for any object uploaded without Custom-Time.
  lifecycle_rule {
    condition {
      age = var.power_raw_retention_days + 30
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}

# ---------------------------------------------------------------------------
# BigQuery
# ---------------------------------------------------------------------------
# Same location as the buckets (required for loads/external tables from GCS).
# Tables and views are created by Dagster assets so they evolve with the code.
resource "google_bigquery_dataset" "nasa_power" {
  dataset_id                 = "nasa_power"
  friendly_name              = "NASA POWER India"
  description                = "NASA POWER daily temperature & precipitation for India grid cells, with region aggregate tables"
  location                   = var.region
  delete_contents_on_destroy = var.force_destroy_buckets

  depends_on = [google_project_service.enabled]
}

# For `dagster dev` on your laptop: tables expire after 7 days.
resource "google_bigquery_dataset" "nasa_power_dev" {
  dataset_id                  = "nasa_power_dev"
  friendly_name               = "NASA POWER India (dev)"
  description                 = "Scratch dataset for local development; tables expire after 7 days"
  location                    = var.region
  default_table_expiration_ms = 7 * 24 * 60 * 60 * 1000
  delete_contents_on_destroy  = true

  depends_on = [google_project_service.enabled]
}

# ---------------------------------------------------------------------------
# Identity
# ---------------------------------------------------------------------------
resource "google_service_account" "run_power" {
  account_id   = "${var.name_prefix}-run-power"
  display_name = "Dagster run worker for the power code location (Cloud Run job)"
  depends_on   = [google_project_service.enabled]
}

# Cloud SQL client and DB-secret access come from local.runtime_service_accounts
# (iam.tf / secrets.tf). Below: data access for this pipeline only.

locals {
  power_bucket_access = {
    compute_logs = google_storage_bucket.compute_logs.name # step stdout/stderr
    power_raw    = google_storage_bucket.power_raw.name
    power_curate = google_storage_bucket.power_curated.name
  }
  power_bucket_roles = ["roles/storage.objectAdmin", "roles/storage.legacyBucketReader"]
  power_bucket_bindings = {
    for pair in setproduct(keys(local.power_bucket_access), local.power_bucket_roles) :
    "${pair[0]}/${pair[1]}" => { bucket = local.power_bucket_access[pair[0]], role = pair[1] }
  }
}

resource "google_storage_bucket_iam_member" "run_power" {
  for_each = local.power_bucket_bindings

  bucket = each.value.bucket
  role   = each.value.role
  member = "serviceAccount:${google_service_account.run_power.email}"
}

# Run query/load jobs (billed to the project) ...
resource "google_project_iam_member" "run_power_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.run_power.email}"
}

# ... and read/write tables only in the two pipeline datasets.
resource "google_bigquery_dataset_iam_member" "run_power_data_editor" {
  for_each = {
    main = google_bigquery_dataset.nasa_power.dataset_id
    dev  = google_bigquery_dataset.nasa_power_dev.dataset_id
  }

  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.run_power.email}"
}

# The daemon launches this job's executions with overrides (runs as run_power).
resource "google_service_account_iam_member" "daemon_actas_run_power" {
  service_account_id = google_service_account.run_power.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.daemon.email}"
}

# ---------------------------------------------------------------------------
# Run worker job for the `power` code location
# ---------------------------------------------------------------------------
resource "google_cloud_run_v2_job" "run_worker_power" {
  count = local.deploy_workloads ? 1 : 0

  name                = local.power_run_worker_job_name
  location            = var.region
  deletion_protection = false

  template {
    task_count  = 1
    parallelism = 1

    template {
      service_account       = google_service_account.run_power.email
      execution_environment = "EXECUTION_ENVIRONMENT_GEN2"
      timeout               = "${var.run_worker_timeout_seconds}s"
      max_retries           = 0

      # Private ranges (Cloud SQL) via the VPC; S3 / geoBoundaries / Google APIs
      # go out directly from Cloud Run.
      vpc_access {
        egress = "PRIVATE_RANGES_ONLY"
        network_interfaces {
          network    = google_compute_network.vpc.id
          subnetwork = google_compute_subnetwork.main.id
          tags       = ["dagster-run-worker"]
        }
      }

      containers {
        image = var.dagster_image
        args  = ["dagster", "--version"] # replaced on every launch

        resources {
          limits = {
            cpu    = var.power_run_worker_cpu
            memory = var.power_run_worker_memory
          }
        }

        dynamic "env" {
          for_each = local.common_env
          content {
            name  = env.key
            value = env.value
          }
        }

        env {
          name = "DAGSTER_PG_PASSWORD"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.db_password.secret_id
              version = "latest"
            }
          }
        }
      }
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.db_password_access,
    google_secret_manager_secret_version.db_password,
    google_project_iam_member.cloudsql_client,
    google_storage_bucket_iam_member.run_power,
    google_bigquery_dataset_iam_member.run_power_data_editor,
  ]
}
