locals {
  services = [
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "compute.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "iap.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "run.googleapis.com",
    "secretmanager.googleapis.com",
    "servicenetworking.googleapis.com",
    "serviceusage.googleapis.com", # needed by the IAP service-agent call below
    "sqladmin.googleapis.com",
    "storage.googleapis.com",
  ]
}

resource "google_project_service" "enabled" {
  for_each = toset(local.services)

  project = var.project_id
  service = each.value

  # Never disable APIs on destroy: other things in the project may use them,
  # and re-enabling is slow. ABANDON (provider 8.x) makes this explicit.
  disable_on_destroy = false
  deletion_policy    = "ABANDON"
}

# The IAP service agent (service-NUMBER@gcp-sa-iap...) has to exist before it
# can be granted run.invoker. The GA provider has no resource for this and
# `gcloud services identity create` is beta-only, so call the Service Usage
# API directly (idempotent). Needs gcloud + curl where Terraform runs.
resource "terraform_data" "iap_service_agent" {
  input = var.project_id

  provisioner "local-exec" {
    interpreter = ["/bin/bash", "-c"]
    command     = <<-EOT
      set -uo pipefail
      URL="https://serviceusage.googleapis.com/v1beta1/projects/${var.project_id}/services/iap.googleapis.com:generateServiceIdentity"
      # Newly enabled APIs can take a few minutes to propagate: retry for ~5 min.
      for attempt in $(seq 1 10); do
        TOKEN="$(gcloud auth application-default print-access-token)" || exit 1
        if curl -sS --fail-with-body -X POST \
            -H "Authorization: Bearer $TOKEN" \
            -H "x-goog-user-project: ${var.project_id}" \
            -H "Content-Type: application/json" \
            -d '{}' "$URL"; then
          echo
          echo "IAP service agent requested for ${var.project_id}"
          exit 0
        fi
        echo
        echo "attempt $attempt failed; retrying in 30s"
        sleep 30
      done
      exit 1
    EOT
  }

  depends_on = [google_project_service.enabled]
}
