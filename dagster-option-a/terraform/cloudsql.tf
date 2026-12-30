# Instance names can't be reused for about a week after deletion, so add a suffix.
resource "random_id" "db_suffix" {
  byte_length = 2
}

resource "google_sql_database_instance" "dagster" {
  name                = "${var.name_prefix}-pg-${random_id.db_suffix.hex}"
  region              = var.region
  database_version    = var.db_version
  deletion_protection = var.deletion_protection

  settings {
    # PostgreSQL 16+ defaults to Enterprise Plus; shared-core tiers need Enterprise.
    edition           = "ENTERPRISE"
    tier              = var.db_tier
    availability_type = "ZONAL" # HA (REGIONAL) roughly doubles compute cost
    activation_policy = "ALWAYS"

    disk_type             = "PD_SSD"
    disk_size             = var.db_disk_size_gb
    disk_autoresize       = true
    disk_autoresize_limit = var.db_disk_autoresize_limit_gb

    deletion_protection_enabled = var.deletion_protection

    # Only Cloud SQL connectors (Auth Proxy, language connectors) may connect:
    # every connection is IAM-authorized (roles/cloudsql.client) and TLS-encrypted.
    connector_enforcement = "REQUIRED"

    ip_configuration {
      ipv4_enabled    = false # no public IP
      private_network = google_compute_network.vpc.id
      ssl_mode        = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      start_time                     = "20:30" # UTC = 02:00 IST
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = 7

      backup_retention_settings {
        retained_backups = 7
      }
    }

    maintenance_window {
      day  = 7  # Sunday
      hour = 21 # UTC = 02:30 IST Monday
    }

    insights_config {
      query_insights_enabled = true
    }

    # Already on so you can move to IAM database authentication later (see README).
    database_flags {
      name  = "cloudsql.iam_authentication"
      value = "on"
    }

    user_labels = local.labels
  }

  depends_on = [google_service_networking_connection.psa]
}

resource "google_sql_database" "dagster" {
  name     = local.db_name
  instance = google_sql_database_instance.dagster.name
}

# Generated per apply and never written to state. It reaches Cloud SQL and
# Secret Manager only when db_password_version changes.
ephemeral "random_password" "db" {
  length  = 32
  special = false
}

resource "google_sql_user" "dagster" {
  name     = local.db_user
  instance = google_sql_database_instance.dagster.name

  password_wo         = ephemeral.random_password.db.result
  password_wo_version = var.db_password_version

  # The user owns Dagster's tables; dropping it before the instance would fail.
  deletion_policy = "ABANDON"
}
