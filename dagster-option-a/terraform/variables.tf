# ---------------------------------------------------------------------------
# Project / placement
# ---------------------------------------------------------------------------
variable "project_id" {
  description = "Dedicated GCP project for the exploration (billing must be enabled)."
  type        = string
}

variable "region" {
  description = "Region for every regional resource. us-central1 is a Tier 1 (cheapest) region."
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Zone for the daemon VM (must be inside var.region)."
  type        = string
  default     = "us-central1-a"
}

variable "name_prefix" {
  description = "Prefix for resource names. If you change it, also change the run worker job name in app/dagster_home/dagster.yaml."
  type        = string
  default     = "dagster"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,14}$", var.name_prefix))
    error_message = "name_prefix must be 2-15 chars: lowercase letters, digits, hyphens, starting with a letter."
  }
}

variable "labels" {
  description = "Extra labels merged into the default labels on every resource."
  type        = map(string)
  default     = {}
}

# ---------------------------------------------------------------------------
# Two-phase deploy switch
# ---------------------------------------------------------------------------
variable "dagster_image" {
  description = <<-EOT
    Full image reference for the Dagster image, ideally pinned by digest, e.g.
    us-central1-docker.pkg.dev/PROJECT/dagster/dagster-explore@sha256:...
    Leave empty for phase 1 (foundation only: network, Cloud SQL, buckets,
    Artifact Registry, IAM). Set it for phase 2 (webserver, run worker job, daemon VM).
  EOT
  type        = string
  default     = ""
}

variable "iap_members" {
  description = "Principals allowed through IAP to the Dagster UI, e.g. [\"user:me@example.com\", \"group:data-eng@example.com\"]."
  type        = list(string)

  validation {
    condition     = length(var.iap_members) > 0 && alltrue([for m in var.iap_members : can(regex("^(user|group|domain|serviceAccount):", m))])
    error_message = "Provide at least one member, each prefixed with user:, group:, domain: or serviceAccount:."
  }
}

# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------
variable "subnet_cidr" {
  description = "Primary range of the regional subnet used by the VM and Cloud Run Direct VPC egress."
  type        = string
  default     = "10.10.0.0/24"
}

variable "psa_prefix_length" {
  description = "Prefix length of the range reserved for Private Services Access (Cloud SQL private IP)."
  type        = number
  default     = 20
}

# ---------------------------------------------------------------------------
# Cloud SQL
# ---------------------------------------------------------------------------
variable "db_tier" {
  description = "Cloud SQL machine tier. Shared-core (db-f1-micro / db-g1-small) is cheapest but has no SLA."
  type        = string
  default     = "db-f1-micro"
}

variable "db_version" {
  description = "Cloud SQL PostgreSQL major version."
  type        = string
  default     = "POSTGRES_17"
}

variable "db_disk_size_gb" {
  description = "Initial SSD size. Auto-resize is on (capped below) and disks never shrink, so start small."
  type        = number
  default     = 10
}

variable "db_disk_autoresize_limit_gb" {
  description = "Upper bound for storage auto-resize (cost guardrail)."
  type        = number
  default     = 50
}

variable "db_password_version" {
  description = "Bump this number to rotate the generated DB password (write-only; never stored in state)."
  type        = number
  default     = 1
}

variable "deletion_protection" {
  description = "Deletion protection on the Cloud SQL instance. Set false only right before teardown."
  type        = bool
  default     = true
}

# ---------------------------------------------------------------------------
# Compute sizing
# ---------------------------------------------------------------------------
variable "daemon_machine_type" {
  description = "Machine type for the dagster-daemon VM."
  type        = string
  default     = "e2-small"
}

variable "webserver_cpu" {
  type    = string
  default = "1"
}

variable "webserver_memory" {
  type    = string
  default = "2Gi"
}

variable "webserver_max_instances" {
  description = "Upper bound on webserver instances (cost guardrail)."
  type        = number
  default     = 2
}

variable "run_worker_cpu" {
  type    = string
  default = "1"
}

variable "run_worker_memory" {
  type    = string
  default = "2Gi"
}

variable "run_worker_timeout_seconds" {
  description = "Cloud Run job task timeout. Keep in sync with run_launcher.config.run_timeout in dagster.yaml (the launcher overrides per execution)."
  type        = number
  default     = 3600
}

# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------
variable "compute_log_retention_days" {
  description = "Delete compute logs (stdout/stderr) older than this."
  type        = number
  default     = 30
}

variable "io_retention_days" {
  description = "Delete IO manager outputs older than this (exploration data only)."
  type        = number
  default     = 14
}

variable "force_destroy_buckets" {
  description = "Allow terraform destroy to delete non-empty buckets. Set true only before teardown."
  type        = bool
  default     = false
}

# ---------------------------------------------------------------------------
# Budget (optional)
# ---------------------------------------------------------------------------
variable "billing_account_id" {
  description = "Billing account ID (XXXXXX-XXXXXX-XXXXXX). Empty = no budget is created."
  type        = string
  default     = ""
}

variable "budget_amount" {
  description = "Monthly budget amount, in budget_currency."
  type        = number
  default     = 50
}

variable "budget_currency" {
  description = "Must match the billing account's currency (e.g. USD or INR)."
  type        = string
  default     = "USD"
}

# ---------------------------------------------------------------------------
# NASA POWER pipeline
# ---------------------------------------------------------------------------
variable "power_run_worker_cpu" {
  description = "CPU for the power code location's run worker (NetCDF parsing)."
  type        = string
  default     = "2"
}

variable "power_run_worker_memory" {
  description = "Memory for the power run worker. /tmp is in-memory on Cloud Run, and downloads land there."
  type        = string
  default     = "4Gi"
}

variable "power_raw_retention_days" {
  description = "Raw global NetCDF copies are deleted this many days after their data date (Custom-Time)."
  type        = number
  default     = 90
}

# ---------------------------------------------------------------------------
# India Weather Explorer web app (viz.tf)
# ---------------------------------------------------------------------------
variable "viz_image" {
  description = <<-EOT
    Image for the web app (viz/), pinned by digest, e.g.
    us-central1-docker.pkg.dev/PROJECT/dagster/power-viz@sha256:...
    Leave empty until the first image is built: only the service account and
    its BigQuery access are created then.
  EOT
  type        = string
  default     = ""
}

variable "viz_iap_members" {
  description = "Principals allowed through IAP to the web app. null = same as iap_members."
  type        = list(string)
  default     = null

  validation {
    condition     = var.viz_iap_members == null || alltrue([for m in coalesce(var.viz_iap_members, []) : can(regex("^(user|group|domain|serviceAccount):", m))])
    error_message = "Each member must be prefixed with user:, group:, domain: or serviceAccount:."
  }
}

variable "viz_max_instances" {
  description = "Upper bound on web app instances (cost guardrail)."
  type        = number
  default     = 2
}

variable "viz_cpu" {
  description = "CPU per web app instance."
  type        = string
  default     = "1"
}

variable "viz_memory" {
  description = "Memory per web app instance."
  type        = string
  default     = "512Mi"
}
