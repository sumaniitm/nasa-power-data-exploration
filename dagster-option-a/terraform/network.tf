# Custom VPC: no default network and its permissive firewall rules.
resource "google_compute_network" "vpc" {
  name                    = "${var.name_prefix}-vpc"
  auto_create_subnetworks = false
  routing_mode            = "REGIONAL"

  depends_on = [google_project_service.enabled]
}

resource "google_compute_subnetwork" "main" {
  name          = "${var.name_prefix}-${var.region}"
  region        = var.region
  network       = google_compute_network.vpc.id
  ip_cidr_range = var.subnet_cidr

  # Lets the daemon VM (no external IP) reach Google APIs, Artifact Registry
  # and Cloud Run Admin without Cloud NAT.
  private_ip_google_access = true
}

# --- Private Services Access for Cloud SQL private IP -----------------------
resource "google_compute_global_address" "psa" {
  name          = "${var.name_prefix}-psa"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = var.psa_prefix_length
  network       = google_compute_network.vpc.id
}

resource "google_service_networking_connection" "psa" {
  network                 = google_compute_network.vpc.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.psa.name]

  # Deleting the peering often fails right after Cloud SQL is deleted
  # ("producer services still using this connection"). Abandon it instead;
  # it disappears with the VPC/project.
  deletion_policy = "ABANDON"
}

# --- Firewall ---------------------------------------------------------------
# Ingress is denied by default (implied rule). The only opening: SSH to the
# daemon VM from Google's IAP TCP-forwarding range.
resource "google_compute_firewall" "iap_ssh_to_daemon" {
  name          = "${var.name_prefix}-allow-iap-ssh"
  network       = google_compute_network.vpc.id
  direction     = "INGRESS"
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["dagster-daemon"]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
