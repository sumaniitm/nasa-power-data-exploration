# ---------------------------------------------------------------------------
# India Weather Explorer (viz/): FastAPI + MapLibre web app on Cloud Run,
# behind IAP (no login code in the app). Plan: note 09 in the vault.
#
# Phase 0 (viz_image empty): only the identity and its read-only data access.
# Phase 1 (viz_image set):   the Cloud Run service, IAP invoker and IAP access.
# ---------------------------------------------------------------------------
locals {
  deploy_viz = var.viz_image != ""
  viz_name   = "power-viz"
}

resource "google_service_account" "viz" {
  account_id   = local.viz_name
  display_name = "India Weather Explorer web app (Cloud Run service ${local.viz_name})"
  depends_on   = [google_project_service.enabled]
}

# Run query jobs, billed to the project ...
resource "google_project_iam_member" "viz_bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.viz.email}"
}

# ... and read tables in nasa_power only (no write, no dev dataset, no GCS).
resource "google_bigquery_dataset_iam_member" "viz_data_viewer" {
  dataset_id = google_bigquery_dataset.nasa_power.dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.viz.email}"
}

resource "google_cloud_run_v2_service" "viz" {
  count = local.deploy_viz ? 1 : 0

  name                = local.viz_name
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL" # browsers reach run.app; IAP authenticates every request
  iap_enabled         = true
  deletion_protection = false

  template {
    service_account                  = google_service_account.viz.email
    max_instance_request_concurrency = 80

    scaling {
      min_instance_count = 0 # scale to zero when nobody is looking
      max_instance_count = var.viz_max_instances
    }

    containers {
      image = var.viz_image

      ports {
        container_port = 8080
      }

      resources {
        limits = {
          cpu    = var.viz_cpu
          memory = var.viz_memory
        }
        cpu_idle          = true # request-based billing
        startup_cpu_boost = true
      }

      env {
        name  = "GOOGLE_CLOUD_PROJECT"
        value = var.project_id
      }
      env {
        name  = "BQ_LOCATION"
        value = google_bigquery_dataset.nasa_power.location
      }
      env {
        name  = "BQ_DATASET"
        value = google_bigquery_dataset.nasa_power.dataset_id
      }
      env {
        name  = "DISPLAY_TZ"
        value = "Asia/Kolkata"
      }

      startup_probe {
        http_get {
          path = "/api/health"
          port = 8080
        }
        initial_delay_seconds = 2
        period_seconds        = 5
        timeout_seconds       = 3
        failure_threshold     = 12
      }
    }
  }

  depends_on = [
    google_project_iam_member.viz_bq_job_user,
    google_bigquery_dataset_iam_member.viz_data_viewer,
  ]
}

# IAP calls the service as its service agent, which needs run.invoker.
resource "google_cloud_run_v2_service_iam_member" "viz_iap_invoker" {
  count = local.deploy_viz ? 1 : 0

  project  = var.project_id
  location = google_cloud_run_v2_service.viz[0].location
  name     = google_cloud_run_v2_service.viz[0].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${local.iap_service_agent}"

  depends_on = [terraform_data.iap_service_agent]
}

# Who may open the app: the same principals as the Dagster UI unless overridden.
# The project-level IAP OAuth client (README step 6) covers this service too.
resource "google_iap_web_cloud_run_service_iam_member" "viz_access" {
  for_each = local.deploy_viz ? toset(coalesce(var.viz_iap_members, var.iap_members)) : toset([])

  project                = var.project_id
  location               = google_cloud_run_v2_service.viz[0].location
  cloud_run_service_name = google_cloud_run_v2_service.viz[0].name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.value
}
