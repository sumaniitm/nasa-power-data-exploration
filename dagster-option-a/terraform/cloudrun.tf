# ---------------------------------------------------------------------------
# Webserver: Cloud Run service behind IAP, scale-to-zero
# ---------------------------------------------------------------------------
resource "google_cloud_run_v2_service" "webserver" {
  count = local.deploy_workloads ? 1 : 0

  name                = "${var.name_prefix}-webserver"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL" # browsers reach run.app; IAP authenticates every request
  iap_enabled         = true
  deletion_protection = false

  template {
    service_account                  = google_service_account.web.email
    execution_environment            = "EXECUTION_ENVIRONMENT_GEN2"
    timeout                          = "3600s" # long-lived UI subscriptions
    max_instance_request_concurrency = 80

    scaling {
      min_instance_count = 0
      max_instance_count = var.webserver_max_instances
    }

    # Direct VPC egress (no Serverless VPC Access connector to pay for).
    # Only private ranges (Cloud SQL private IP) use the VPC.
    vpc_access {
      egress = "PRIVATE_RANGES_ONLY"
      network_interfaces {
        network    = google_compute_network.vpc.id
        subnetwork = google_compute_subnetwork.main.id
        tags       = ["dagster-webserver"]
      }
    }

    containers {
      image = var.dagster_image
      # The image ENTRYPOINT starts the Cloud SQL Auth Proxy, then runs these args.
      args = ["dagster-webserver", "-h", "0.0.0.0", "-p", "8080", "-w", "/opt/dagster/app/workspace.yaml"]

      ports {
        container_port = 8080
      }

      resources {
        limits = {
          cpu    = var.webserver_cpu
          memory = var.webserver_memory
        }
        cpu_idle          = true # request-based billing
        startup_cpu_boost = true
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

      # Loading code locations can take a while on a cold start.
      startup_probe {
        http_get {
          path = "/server_info"
          port = 8080
        }
        initial_delay_seconds = 5
        period_seconds        = 10
        timeout_seconds       = 5
        failure_threshold     = 30
      }
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.db_password_access,
    google_secret_manager_secret_version.db_password,
    google_project_iam_member.cloudsql_client,
  ]
}

# IAP calls the service as its service agent, which needs run.invoker.
resource "google_cloud_run_v2_service_iam_member" "iap_invoker" {
  count = local.deploy_workloads ? 1 : 0

  project  = var.project_id
  location = google_cloud_run_v2_service.webserver[0].location
  name     = google_cloud_run_v2_service.webserver[0].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${local.iap_service_agent}"

  depends_on = [terraform_data.iap_service_agent]
}

# Who may sign in to the Dagster UI.
resource "google_iap_web_cloud_run_service_iam_member" "ui_access" {
  for_each = local.deploy_workloads ? toset(var.iap_members) : toset([])

  project                = var.project_id
  location               = google_cloud_run_v2_service.webserver[0].location
  cloud_run_service_name = google_cloud_run_v2_service.webserver[0].name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.value
}

# ---------------------------------------------------------------------------
# Run worker: Cloud Run job executed once per Dagster run by the daemon.
# CloudRunRunLauncher overrides the args (dagster api execute_run ...) and
# timeout per execution.
# ---------------------------------------------------------------------------
resource "google_cloud_run_v2_job" "run_worker" {
  count = local.deploy_workloads ? 1 : 0

  name                = local.run_worker_job_name
  location            = var.region
  deletion_protection = false

  template {
    task_count  = 1
    parallelism = 1

    template {
      service_account       = google_service_account.run.email
      execution_environment = "EXECUTION_ENVIRONMENT_GEN2"
      timeout               = "${var.run_worker_timeout_seconds}s"
      # Let Dagster's retry policies decide. A Cloud Run retry would re-run
      # the same Dagster run ID and bill twice for one failure.
      max_retries = 0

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
        # Placeholder, replaced on every launch. Harmless if executed by hand.
        args = ["dagster", "--version"]

        resources {
          limits = {
            cpu    = var.run_worker_cpu
            memory = var.run_worker_memory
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
  ]
}
