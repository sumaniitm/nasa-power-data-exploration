output "image_repository" {
  description = "Push the Dagster image here (scripts/build_and_push.sh does it)."
  value       = local.image_repository
}

output "cloud_sql_connection_name" {
  value = google_sql_database_instance.dagster.connection_name
}

output "compute_log_bucket" {
  value = google_storage_bucket.compute_logs.name
}

output "io_bucket" {
  value = google_storage_bucket.io.name
}

output "run_worker_job_name" {
  description = "Must match run_launcher.config.job_name_by_code_location in dagster.yaml."
  value       = local.run_worker_job_name
}

output "webserver_url" {
  description = "Dagster UI (sign in through IAP)."
  value       = local.deploy_workloads ? google_cloud_run_v2_service.webserver[0].uri : "not deployed yet: set dagster_image and apply again"
}

output "daemon_ssh_command" {
  value = local.deploy_workloads ? "gcloud compute ssh ${google_compute_instance.daemon[0].name} --zone ${var.zone} --project ${var.project_id} --tunnel-through-iap" : "not deployed yet"
}

output "daemon_logs_command" {
  value = local.deploy_workloads ? "gcloud logging read 'resource.type=\"gce_instance\" AND resource.labels.instance_id=\"${google_compute_instance.daemon[0].instance_id}\"' --project ${var.project_id} --freshness 1h --limit 100" : "not deployed yet"
}

output "power_buckets" {
  value = {
    raw     = google_storage_bucket.power_raw.name
    curated = google_storage_bucket.power_curated.name
  }
}

output "power_bigquery_datasets" {
  value = {
    main = "${var.project_id}.${google_bigquery_dataset.nasa_power.dataset_id}"
    dev  = "${var.project_id}.${google_bigquery_dataset.nasa_power_dev.dataset_id}"
  }
}

output "power_run_worker_job_name" {
  value = local.power_run_worker_job_name
}

output "viz_service_account" {
  description = "Identity of the web app (BigQuery job user + nasa_power data viewer)."
  value       = google_service_account.viz.email
}

output "viz_url" {
  description = "India Weather Explorer (sign in through IAP)."
  value       = local.deploy_viz ? google_cloud_run_v2_service.viz[0].uri : "not deployed yet: set viz_image and apply again"
}
