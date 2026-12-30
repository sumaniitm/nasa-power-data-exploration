data "google_project" "this" {
  project_id = var.project_id
}

locals {
  deploy_workloads = var.dagster_image != ""

  labels = merge({
    app        = "dagster"
    env        = "explore"
    managed-by = "terraform"
  }, var.labels)

  # Must match workspace.yaml (location_name) and dagster.yaml (run launcher).
  code_location_name        = "dagster_explore"
  run_worker_job_name       = "${var.name_prefix}-run-worker"
  power_code_location_name  = "power"
  power_run_worker_job_name = "${var.name_prefix}-run-worker-power"

  db_name = "dagster"
  db_user = "dagster"

  ar_repository_id = var.name_prefix
  image_repository = "${var.region}-docker.pkg.dev/${var.project_id}/${local.ar_repository_id}"

  # Non-secret runtime config shared by webserver, daemon and run workers.
  # dagster.yaml reads these through {env: ...}.
  common_env = {
    GOOGLE_CLOUD_PROJECT       = var.project_id
    GOOGLE_CLOUD_REGION        = var.region
    CLOUD_SQL_INSTANCE         = google_sql_database_instance.dagster.connection_name
    DAGSTER_PG_USER            = local.db_user
    DAGSTER_PG_DB              = local.db_name
    DAGSTER_COMPUTE_LOG_BUCKET = google_storage_bucket.compute_logs.name
    DAGSTER_IO_BUCKET          = google_storage_bucket.io.name
    # NASA POWER pipeline (power code location)
    DAGSTER_POWER_RAW_BUCKET     = google_storage_bucket.power_raw.name
    DAGSTER_POWER_CURATED_BUCKET = google_storage_bucket.power_curated.name
    DAGSTER_POWER_BQ_DATASET     = google_bigquery_dataset.nasa_power.dataset_id
  }

  runtime_service_accounts = {
    web    = google_service_account.web.email
    daemon = google_service_account.daemon.email
    run    = google_service_account.run.email
    power  = google_service_account.run_power.email
  }

  iap_service_agent = "service-${data.google_project.this.number}@gcp-sa-iap.iam.gserviceaccount.com"
}

# Fails the plan with a warning if dagster.yaml points the code location at a
# different Cloud Run job than the one Terraform creates.
check "dagster_yaml_run_worker_job" {
  assert {
    condition = try(
      yamldecode(file("${path.module}/../app/dagster_home/dagster.yaml")).run_launcher.config.job_name_by_code_location[local.code_location_name],
      ""
    ) == local.run_worker_job_name
    error_message = "app/dagster_home/dagster.yaml must map code location '${local.code_location_name}' to Cloud Run job '${local.run_worker_job_name}'."
  }
}

check "dagster_yaml_power_run_worker_job" {
  assert {
    condition = try(
      yamldecode(file("${path.module}/../app/dagster_home/dagster.yaml")).run_launcher.config.job_name_by_code_location[local.power_code_location_name],
      ""
    ) == local.power_run_worker_job_name
    error_message = "app/dagster_home/dagster.yaml must map code location '${local.power_code_location_name}' to Cloud Run job '${local.power_run_worker_job_name}'."
  }
}
