---
tags: [gcp, dagster, services, apis]
created: 2026-11-24
---

# Dagster on GCP — Services and APIs

Back to [[00 - Dagster on GCP (Index)]] · Architecture in [[01 - Deployment Options & Recommended Architecture]]

## 1. Core services (Option A — Lean serverless)

| Service | Used for | API to enable | Required? |
|---|---|---|---|
| **Cloud Run** | Webserver (service) and run workers (jobs); optionally daemon (worker pool) | `run.googleapis.com` | Yes |
| **Compute Engine** | Daemon VM; also provides VPC networking used everywhere | `compute.googleapis.com` | Yes |
| **Cloud SQL for PostgreSQL** | Dagster run/event/schedule storage | `sqladmin.googleapis.com` (Admin API, also needed by the Auth Proxy/connectors) | Yes |
| **Service Networking** | Private Services Access (VPC peering) so Cloud SQL gets a private IP | `servicenetworking.googleapis.com` | Yes (for private IP) |
| **Cloud Storage** | GCS compute log manager, IO manager, staging data | `storage.googleapis.com` | Yes |
| **Artifact Registry** | Docker images for webserver/daemon/run worker | `artifactregistry.googleapis.com` | Yes |
| **Secret Manager** | DB password (if not using IAM DB auth), source-system API keys | `secretmanager.googleapis.com` | Yes |
| **IAM / Service Account Credentials** | Per-component service accounts, impersonation | `iam.googleapis.com`, `iamcredentials.googleapis.com` | Yes |
| **Identity-Aware Proxy** | Google sign-in in front of the webserver; IAP TCP tunnel for SSH to the daemon VM | `iap.googleapis.com` | Yes |
| **Cloud Logging / Monitoring** | Container logs, uptime checks, alerting | `logging.googleapis.com`, `monitoring.googleapis.com` | On by default |
| **Cloud Resource Manager** | Project/org policy and IAM management via gcloud/Terraform | `cloudresourcemanager.googleapis.com` | Yes (for IaC) |

## 2. Supporting / optional services

| Service | Used for | API |
|---|---|---|
| Cloud Build | Build images in GCP instead of CI runners | `cloudbuild.googleapis.com` |
| Security Token Service | Workload Identity Federation for GitHub Actions (no SA keys) | `sts.googleapis.com` |
| Artifact Analysis | Vulnerability scanning of pushed images | `containerscanning.googleapis.com` |
| Cloud Billing Budgets | Budgets/alerts from Terraform or gcloud | `billingbudgets.googleapis.com` |
| BigQuery | Example asset storage / BigQuery IO manager; billing export analysis | `bigquery.googleapis.com` |
| Cloud Scheduler | Only if you want to stop/start resources on a timer outside Dagster | `cloudscheduler.googleapis.com` |
| Cloud NAT | Only if run workers must call external systems from a **static** egress IP | (part of `compute`) |
| GKE (Option B/C) | Autopilot cluster for Helm chart or Dagster+ agent | `container.googleapis.com` |

## 3. Enable command (Option A)

```bash
PROJECT_ID=dagster-explore-dev
gcloud config set project "$PROJECT_ID"

gcloud services enable \
  run.googleapis.com \
  compute.googleapis.com \
  sqladmin.googleapis.com \
  servicenetworking.googleapis.com \
  storage.googleapis.com \
  artifactregistry.googleapis.com \
  secretmanager.googleapis.com \
  iam.googleapis.com \
  iamcredentials.googleapis.com \
  iap.googleapis.com \
  logging.googleapis.com \
  monitoring.googleapis.com \
  cloudresourcemanager.googleapis.com \
  sts.googleapis.com \
  billingbudgets.googleapis.com
# optional: cloudbuild.googleapis.com containerscanning.googleapis.com bigquery.googleapis.com container.googleapis.com
```

## 4. Service accounts (one per component)

| Service account | Runs | Minimum roles (scope as narrowly as possible) |
|---|---|---|
| `sa-dagster-web` | Cloud Run webserver | `roles/cloudsql.client`, `roles/cloudsql.instanceUser` (IAM DB auth); `roles/storage.objectViewer` on the compute-log bucket; `roles/secretmanager.secretAccessor` on specific secrets only |
| `sa-dagster-daemon` | Daemon VM | Same DB roles; `roles/run.jobsExecutorWithOverrides` **on the run-worker job(s)** (the launcher passes args/env overrides); `roles/run.viewer`; log writer/metric writer for the VM |
| `sa-dagster-run` | Cloud Run job (run worker) | DB roles; `roles/storage.objectAdmin` on the IO/compute-log buckets only; data roles for what the assets touch (e.g. `roles/bigquery.jobUser` on project + `roles/bigquery.dataEditor` on specific datasets) |
| `sa-dagster-deployer` | CI (GitHub Actions via WIF, or Cloud Build) | `roles/artifactregistry.writer` on the repo; `roles/run.developer`; `roles/iam.serviceAccountUser` **on the three runtime SAs only** |

Notes:
- Don't use the Compute Engine default service account for anything.
- If the webserver should terminate runs from the UI, it also needs permission to cancel Cloud Run job executions. Check which permission the launcher's terminate path calls.
- One run-worker job + SA **per code location** is the cleanest way to limit blast radius later.

## 5. Python packages

| Package | For |
|---|---|
| `dagster`, `dagster-webserver` | Core + UI |
| `dagster-postgres` | Postgres instance storage |
| `dagster-gcp` | GCS compute logs, GCS/BigQuery IO managers, BigQuery resources |
| `dagster-contrib-gcp` | `CloudRunRunLauncher` (community-supported) |
| `dagster-k8s` | Option B (`K8sRunLauncher`, Helm chart) |
| `dagster-cloud` | Option C (Dagster+ agent / CLI) |

Pin all `dagster-*` packages to the same release line in one image (e.g. via `uv` lock file).

## Sources
- [Dagster docs — Deploying Dagster to GCP](https://docs.dagster.io/deployment/guides/gcp)
- [PyPI — dagster-contrib-gcp](https://pypi.org/project/dagster-contrib-gcp/)
- [Cloud Run — Connect to Cloud SQL](https://docs.cloud.google.com/run/docs/configuring/connect-cloudsql)
- [Cloud SQL Auth Proxy README](https://github.com/GoogleCloudPlatform/cloud-sql-proxy)
- [IAP for Cloud Run](https://docs.cloud.google.com/iap/docs/enabling-cloud-run)
