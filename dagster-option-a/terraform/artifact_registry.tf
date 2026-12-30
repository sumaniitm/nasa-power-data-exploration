resource "google_artifact_registry_repository" "dagster" {
  repository_id = local.ar_repository_id
  location      = var.region
  format        = "DOCKER"
  description   = "Dagster images (webserver, daemon and run worker share one image)"

  cleanup_policy_dry_run = false

  # KEEP wins over DELETE: the 10 newest versions are always kept.
  cleanup_policies {
    id     = "keep-10-most-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 10
    }
  }

  cleanup_policies {
    id     = "delete-untagged-after-7d"
    action = "DELETE"
    condition {
      tag_state  = "UNTAGGED"
      older_than = "604800s"
    }
  }

  cleanup_policies {
    id     = "delete-anything-after-30d"
    action = "DELETE"
    condition {
      tag_state  = "ANY"
      older_than = "2592000s"
    }
  }

  depends_on = [google_project_service.enabled]
}

# The daemon VM pulls the image with its own identity. Cloud Run pulls with the
# Cloud Run service agent, which can already read same-project repositories.
resource "google_artifact_registry_repository_iam_member" "daemon_pull" {
  location   = google_artifact_registry_repository.dagster.location
  repository = google_artifact_registry_repository.dagster.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.daemon.email}"
}
