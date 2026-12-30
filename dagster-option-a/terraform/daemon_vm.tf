data "google_compute_image" "cos" {
  family  = "cos-stable"
  project = "cos-cloud"
}

locals {
  daemon_env = merge(local.common_env, {
    # The VM has no native Secret Manager env injection; the image entrypoint
    # resolves this secret into DAGSTER_PG_PASSWORD at startup.
    DAGSTER_PG_PASSWORD_SECRET = "${google_secret_manager_secret.db_password.id}/versions/latest"
  })

  daemon_user_data = templatefile("${path.module}/templates/daemon-cloud-init.yaml.tftpl", {
    image     = var.dagster_image
    registry  = "${var.region}-docker.pkg.dev"
    env_flags = join(" ", [for k in sort(keys(local.daemon_env)) : "-e ${k}=${local.daemon_env[k]}"])
  })
}

# Changing the image or the startup config replaces the VM: cloud-init only
# applies user-data at boot, and replacement guarantees a single daemon.
resource "terraform_data" "daemon_image" {
  input = {
    image     = var.dagster_image
    user_data = sha256(local.daemon_user_data)
  }
}

resource "google_compute_instance" "daemon" {
  count = local.deploy_workloads ? 1 : 0

  name         = "${var.name_prefix}-daemon"
  zone         = var.zone
  machine_type = var.daemon_machine_type
  tags         = ["dagster-daemon"]

  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = data.google_compute_image.cos.self_link
      size  = 10
      type  = "pd-balanced"
    }
  }

  # No access_config block = no external IP. Private Google Access on the
  # subnet covers Artifact Registry, Secret Manager and the Cloud Run Admin API.
  network_interface {
    subnetwork = google_compute_subnetwork.main.id
  }

  service_account {
    email  = google_service_account.daemon.email
    scopes = ["cloud-platform"] # IAM roles do the restricting
  }

  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }

  metadata = {
    enable-oslogin            = "TRUE"
    block-project-ssh-keys    = "TRUE"
    google-logging-enabled    = "true"
    google-monitoring-enabled = "true"
    user-data                 = local.daemon_user_data
  }

  lifecycle {
    replace_triggered_by = [terraform_data.daemon_image]
    # cos-stable resolves to the newest COS build on every plan; without this, each
    # COS release would force a VM replacement. The VM still picks up the latest
    # COS whenever it is replaced for an image or startup-config change.
    ignore_changes = [boot_disk[0].initialize_params[0].image]
  }

  depends_on = [
    google_artifact_registry_repository_iam_member.daemon_pull,
    google_secret_manager_secret_iam_member.db_password_access,
    google_secret_manager_secret_version.db_password,
    google_project_iam_member.cloudsql_client,
    google_project_iam_member.daemon_run_launcher,
    google_cloud_run_v2_job.run_worker,
  ]
}
