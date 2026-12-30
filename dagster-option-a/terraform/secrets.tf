resource "google_secret_manager_secret" "db_password" {
  secret_id = "${var.name_prefix}-pg-password"

  # Keep secret material in the chosen region.
  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }

  depends_on = [google_project_service.enabled]
}

resource "google_secret_manager_secret_version" "db_password" {
  secret = google_secret_manager_secret.db_password.id

  secret_data_wo         = ephemeral.random_password.db.result
  secret_data_wo_version = var.db_password_version
}

# Every runtime identity reads the DB password; nothing else.
resource "google_secret_manager_secret_iam_member" "db_password_access" {
  for_each = local.runtime_service_accounts

  secret_id = google_secret_manager_secret.db_password.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${each.value}"
}
