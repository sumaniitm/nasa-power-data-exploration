# One service account per component. None of them get keys.
resource "google_service_account" "web" {
  account_id   = "${var.name_prefix}-web"
  display_name = "Dagster webserver (Cloud Run service)"
  depends_on   = [google_project_service.enabled]
}

resource "google_service_account" "daemon" {
  account_id   = "${var.name_prefix}-daemon"
  display_name = "Dagster daemon (Compute Engine VM)"
  depends_on   = [google_project_service.enabled]
}

resource "google_service_account" "run" {
  account_id   = "${var.name_prefix}-run"
  display_name = "Dagster run worker (Cloud Run job)"
  depends_on   = [google_project_service.enabled]
}

# --- Cloud SQL: connect only to this instance -------------------------------
# Every component runs Dagster code that writes to the instance DB
# (run workers write event logs directly), so all three need cloudsql.client.
resource "google_project_iam_member" "cloudsql_client" {
  for_each = local.runtime_service_accounts

  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${each.value}"

  condition {
    title       = "only-${google_sql_database_instance.dagster.name}"
    description = "Limit Cloud SQL access to the Dagster instance"
    expression  = "resource.type == 'sqladmin.googleapis.com/Instance' && resource.name == 'projects/${var.project_id}/instances/${google_sql_database_instance.dagster.name}'"
  }
}

# --- Cloud Run job execution (run launcher) --------------------------------
# Exactly what dagster_contrib_gcp's CloudRunRunLauncher calls:
#   launch -> jobs.run with arg/env overrides (needs run.jobs.run AND run.jobs.runWithOverrides)
#   health -> executions.get      terminate -> executions.cancel
resource "google_project_iam_custom_role" "run_launcher" {
  role_id     = "${replace(var.name_prefix, "-", "_")}_run_launcher"
  title       = "Dagster run launcher"
  description = "Launch, monitor and cancel Dagster run-worker Cloud Run job executions"
  permissions = [
    "run.executions.cancel",
    "run.executions.get",
    "run.jobs.get",
    "run.jobs.run",
    "run.jobs.runWithOverrides",
    "run.operations.get",
  ]

  depends_on = [google_project_service.enabled]
}

resource "google_project_iam_custom_role" "run_terminator" {
  role_id     = "${replace(var.name_prefix, "-", "_")}_run_terminator"
  title       = "Dagster run terminator"
  description = "Inspect and cancel Dagster run-worker executions (Terminate button in the UI)"
  permissions = [
    "run.executions.cancel",
    "run.executions.get",
    "run.jobs.get",
  ]

  depends_on = [google_project_service.enabled]
}

# Bound at project level because execution-level permissions are checked on
# execution resources. The project is dedicated and the roles are narrow.
resource "google_project_iam_member" "daemon_run_launcher" {
  project = var.project_id
  role    = google_project_iam_custom_role.run_launcher.id
  member  = "serviceAccount:${google_service_account.daemon.email}"
}

# QueuedRunCoordinator means the webserver never launches runs, but run
# termination from the UI calls the launcher from the webserver process.
resource "google_project_iam_member" "web_run_terminator" {
  project = var.project_id
  role    = google_project_iam_custom_role.run_terminator.id
  member  = "serviceAccount:${google_service_account.web.email}"
}

# Executing a job with overrides runs code as the job's service account, so
# the daemon is allowed to act as the run worker SA.
resource "google_service_account_iam_member" "daemon_actas_run" {
  service_account_id = google_service_account.run.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.daemon.email}"
}

# --- VM agent permissions (logs + metrics from Container-Optimized OS) ------
resource "google_project_iam_member" "daemon_log_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.daemon.email}"
}

resource "google_project_iam_member" "daemon_metric_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.daemon.email}"
}
