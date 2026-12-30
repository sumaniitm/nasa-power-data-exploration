---
tags: [gcp, dagster, terraform, option-a]
created: 2026-11-30
---

# Dagster on GCP — Option A (Lean serverless) in Terraform

Implements [[01 - Deployment Options & Recommended Architecture#Option A — Lean serverless (recommended to start)|Option A]]. Security choices follow [[03 - Security Best Practices]]. Cost levers follow [[04 - Cost Best Practices & Estimates]].

## What gets created

| Layer | Resource | Notes |
|---|---|---|
| APIs | 14 `google_project_service` | Never disabled on destroy |
| Network | VPC + regional subnet (Private Google Access), PSA range + peering, 1 firewall rule | Only ingress: SSH from IAP's range to the daemon |
| Metadata DB | Cloud SQL Postgres 17, Enterprise, `db-f1-micro`, zonal, **private IP only**, connectors required, PITR, deletion protection | Password generated **write-only**, never in state |
| Secrets | Secret Manager secret (regional replica) with the DB password | Per-SA accessor bindings |
| Storage | `…-compute-logs` and `…-io` buckets | UBLA, public access prevention, soft delete off, lifecycle delete |
| Images | Artifact Registry Docker repo | Cleanup: keep 10, delete untagged after 7d, delete anything after 30d |
| Identity | 3 service accounts (`web`, `daemon`, `run`) + 2 custom roles | No keys; Cloud SQL access conditioned to this one instance |
| UI | Cloud Run service `dagster-webserver`, **IAP enabled directly**, min 0 / max 2, Direct VPC egress | IAP service agent gets `run.invoker`; your principals get `iap.httpsResourceAccessor` |
| Runs | Cloud Run job `dagster-run-worker` | Executed once per run by `CloudRunRunLauncher`; retries 0 |
| Daemon | `e2-small` Container-Optimized OS VM, no external IP, Shielded VM, OS Login | Runs the image via systemd from cloud-init; replaced when the image changes |
| Budget | Optional `google_billing_budget` | Set `billing_account_id` |

```mermaid
flowchart LR
  U[Browser] -->|Google sign-in| IAP
  IAP --> W[Cloud Run: dagster-webserver]
  D[VM: dagster-daemon] -->|jobs.run with overrides| J[Cloud Run job: dagster-run-worker]
  W & D & J -->|Auth Proxy in image, private IP| SQL[(Cloud SQL Postgres)]
  J --> GCS[(GCS: io + compute-logs)]
  W -->|read logs| GCS
```

## Layout

```
dagster-option-a/
├── README.md                      ← this note
├── app/                           ← one image for webserver, daemon and run worker
│   ├── Dockerfile                 (python:3.12-slim + Cloud SQL Auth Proxy, non-root)
│   ├── docker-entrypoint.sh       (starts proxy, resolves secret, forwards signals)
│   ├── requirements.txt           (dagster 1.13.31 / libs 0.29.31, contrib-gcp 0.0.10)
│   ├── workspace.yaml
│   ├── dagster_home/dagster.yaml  (Postgres, QueuedRunCoordinator, CloudRunRunLauncher, GCS logs)
│   └── dagster_explore/definitions.py  (2 assets + stopped schedule, GCS IO manager)
├── scripts/build_and_push.sh      (buildx linux/amd64 → Artifact Registry → prints digest)
└── terraform/
    ├── versions.tf  providers.tf  variables.tf  locals.tf  outputs.tf
    ├── apis.tf  network.tf  iam.tf  secrets.tf  storage.tf  artifact_registry.tf
    ├── cloudsql.tf  cloudrun.tf  daemon_vm.tf  budget.tf
    ├── templates/daemon-cloud-init.yaml.tftpl
    ├── terraform.tfvars.example
    └── backend.tf.example
```

## Design decisions worth knowing

- **One image, Auth Proxy inside it.** `docker-entrypoint.sh` starts `cloud-sql-proxy --private-ip` on `127.0.0.1:5432`, runs the Dagster command, and stops the proxy when the command exits. This works the same on Cloud Run services, Cloud Run jobs (no sidecar that keeps a job task alive) and the VM. With `connector_enforcement = REQUIRED`, only identities with `roles/cloudsql.client` on this instance can connect at all.
- **No `ENTRYPOINT` games.** `CloudRunRunLauncher` overrides only the container *args* with `dagster api execute_run …`. These replace `CMD`, and the fixed `ENTRYPOINT` still wraps them.
- **`QueuedRunCoordinator`.** Only the daemon launches runs, so only `dagster-daemon` gets `run.jobs.runWithOverrides`. The webserver gets only `executions.get/cancel` for the Terminate button.
- **Code baked into the image.** No separate gRPC code-server service, so there's no need to open `run.invoker` to `allUsers`.
- **Write-only DB password.** `ephemeral "random_password"` → `google_sql_user.password_wo` + `google_secret_manager_secret_version.secret_data_wo`. To rotate, bump `db_password_version` and apply. Running revisions pick up `latest` on their next start.
- **Two-phase apply.** `dagster_image = ""` creates only the foundation. Setting it creates the webserver, job and daemon.
- **Daemon singleton.** Changing `dagster_image` *replaces* the VM (destroy, then create), so two daemons never run at once.
- **A `check` block** fails loudly (as a warning) if `dagster.yaml` maps the code location to a different job name than Terraform creates.

## Prerequisites

- A **dedicated project** with billing enabled. You need Owner (or equivalent) on it, plus Billing Costs Manager if you want the budget.
- Local tools: Terraform **≥ 1.11**, `gcloud`, Docker with `buildx`.
- Auth for Terraform: `gcloud auth application-default login`.
- Optional but recommended, if the project is in an organization: org policies from [[03 - Security Best Practices#1. Project & org structure]].

## Deploy

### 1. Point gcloud at the project
```bash
export PROJECT_ID=dagster-explore-dev REGION=us-central1
gcloud config set project "$PROJECT_ID"
gcloud auth application-default login
gcloud auth application-default set-quota-project "$PROJECT_ID"
```

### 2. (Recommended) Remote state bucket
```bash
gcloud storage buckets create "gs://${PROJECT_ID}-tfstate" \
  --location="$REGION" --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets update "gs://${PROJECT_ID}-tfstate" --versioning
cd terraform && cp backend.tf.example backend.tf   # set bucket = "<PROJECT_ID>-tfstate"
```

### 3. Variables
```bash
cp terraform.tfvars.example terraform.tfvars   # set project_id, iap_members; leave dagster_image = ""
```

### 4. Phase 1 — foundation (~15 min, mostly Cloud SQL)
```bash
terraform init
terraform apply
```

### 5. Build and push the image
```bash
cd ..
./scripts/build_and_push.sh "$PROJECT_ID" "$REGION"
# prints: dagster_image = "us-central1-docker.pkg.dev/<project>/dagster/dagster-explore@sha256:..."
```
Paste that line into `terraform/terraform.tfvars`. `--platform linux/amd64` matters on Apple Silicon: an arm64 image won't start on Cloud Run or the e2 VM.

### 6. (Only if the project has no organization, e.g. a personal Gmail project) one-time IAP OAuth setup
Symptom if skipped: the UI shows **"Empty Google Account OAuth client ID(s)/secret(s)."** Google doesn't let OAuth clients for external users be created programmatically, so this is manual (once per project). Terraform doesn't manage it, so later applies won't undo it.
1. **Google Auth Platform → Audience**: user type **External**; under **Test users** add every account in `iap_members`. **Branding**: app name + support email filled in.
2. **Clients → Create client**: type **Web application** (e.g. `dagster-iap`). Copy the client ID and secret. Edit the client and add the authorized redirect URI `https://iap.googleapis.com/v1/oauth/clientIds/CLIENT_ID:handleRedirect`.
3. Attach it to IAP at project level (run outside the vault and delete the file afterwards, since it holds the secret):
   ```bash
   cat > /tmp/iap_settings.yaml <<'EOF'
   access_settings:
     oauth_settings:
       client_id: CLIENT_ID
       client_secret: CLIENT_SECRET
   EOF
   gcloud iap settings set /tmp/iap_settings.yaml --project=<PROJECT_ID> && rm /tmp/iap_settings.yaml
   ```
   Alternative in the console: **Cloud Run → dagster-webserver → Security → IAP → Edit policy → Configure in IAP → Auto generate credentials**.
4. Open the UI in an incognito window. Expect a "Google hasn't verified this app" screen; click **Continue** (it's your own app in testing mode).

Inside a Workspace/Cloud Identity org with internal users, skip this step.

### 7. Phase 2 — workloads
```bash
cd terraform
terraform apply
terraform output webserver_url
```
Open the URL, sign in with an `iap_members` account, and you should see the `dagster_explore` code location.

### 8. Smoke test
1. **Assets → Materialize all.** The run shows *Queued*, then *Starting*, then *Started*.
2. `gcloud run jobs executions list --job dagster-run-worker --region "$REGION"` should show one execution.
3. The run's step logs (stdout) load from the compute-logs bucket. `gcloud storage ls gs://${PROJECT_ID}-dagster-io/io/` shows the pickled outputs.
4. Click **Terminate** on a long run to check the webserver's cancel permission.
5. Optionally turn on the `daily_explore` schedule to check the daemon.

## NASA POWER pipeline (`power` code location)

End-to-end walkthrough of every asset, job, schedule and sensor: [PIPELINE_DETAILS.md](PIPELINE_DETAILS.md).

The `power_daily_refresh` schedule runs by default (07:30 IST). `map_geo` (web-app map shapes, `terraform/viz.tf`) is built by `power_rollups_job` / the roll-up sensor.
Design: [[06 - NASA POWER India Pipeline Design]]. Code is in `app/power_pipeline/`; infrastructure is in `terraform/power.tf`.

What it adds:
- the BigQuery APIs;
- buckets `…-power-curated` (India Parquet, one file per month) and `…-power-raw` (raw global NetCDF, deleted 90 days after the data date);
- BigQuery datasets `nasa_power` and `nasa_power_dev` (tables expire after 7 days);
- service account `dagster-run-power`;
- Cloud Run job `dagster-run-worker-power` (2 vCPU / 4 GiB).

| Asset | Partitions | BigQuery / GCS output | Triggered by |
|---|---|---|---|
| `india_states` | - | table `states` (geoBoundaries ADM1 + region) | `power_reference_job` |
| `india_grid_cells` | - | table `grid_cells` (cells overlapping India, state/region, area weights) | `power_reference_job` |
| `power_met_daily_india` | monthly from 2010-01 | `gs://…-power-curated/met_daily/year=YYYY/month=MM/part-000.parquet` | `power_monthly_job` (backfill, schedule) |
| `bq_met_daily` (+ check `met_daily_quality`) | monthly | table `met_daily` (cell × day; monthly partitions, clustered region/state/cell) | `power_monthly_job` |
| `bq_region_daily` | monthly | table `region_daily` (region × day incl. `India`; monthly partitions) | `power_monthly_job` |
| `bq_region_monthly`, `bq_region_annual`, `bq_region_monsoon`, `bq_region_annual_anomaly`, `bq_cell_annual`, `bq_map_geo` | - | tables `region_monthly`, `region_annual`, `region_monsoon`, `region_annual_anomaly`, `cell_annual`, `map_geo` (rebuilt with CTAS) | **declarative automation** (`eager()`, sensor `power_rollups_automation`), or `power_rollups_job` |

All outputs are **native BigQuery tables**; there are no views.

### Deploy
1. `terraform apply` with the current image. This creates the new infrastructure; the daemon VM is replaced because of the new env vars.
2. Run the local smoke test below for 2025-01.
3. `./scripts/build_and_push.sh dagster-explore-dev us-central1`, update `dagster_image`, then `terraform apply`.
4. In the Dagster UI, open the **power** code location:
   1. Launch `power_reference_job`. If `india_states` fails with unmapped names, add them to `app/power_pipeline/regions.py` (`REGION_BY_STATE` or `ALIASES`).
   2. Materialize `power_monthly_job` for partition `2025-01-01`, then check `nasa_power.met_daily` and `nasa_power.region_daily` in BigQuery.
   3. Backfill `power_monthly_job` from `2010-01-01` to the current month. That's about 34 Cloud Run executions at 6 months each, with at most 5 running at once.
   4. The roll-up tables build themselves once every monthly partition exists (sensor `power_rollups_automation`, running by default, checks every 5 min). To build them right away, launch `power_rollups_job`.
   5. The `power_daily_refresh` schedule (07:30 IST; re-processes the last 3 months) runs by default; check it shows RUNNING under Automation. Roll-ups refresh automatically after each refresh.

### Local development (laptop)
**Recommended: in Docker.** This runs the same linux/amd64 image Cloud Run uses, so there's no Python setup on the Mac. Recent `cryptography` releases ship no Intel-macOS wheels, and a venv would have to compile them with Rust and OpenSSL.
```bash
gcloud auth application-default login          # once; the script mounts these credentials read-only
./scripts/dev_power_docker.sh dagster-explore-dev
```
The first build takes a few minutes. Open http://localhost:3000 and run `power_reference_job`, then `power_monthly_job` for `2025-01-01`, then `power_rollups_job`. `app/power_pipeline/` is mounted live: edit on the Mac, then click **Reload** in the UI. Writes go to `gs://…-power-curated/dev/` (deleted after 14 days) and BigQuery `nasa_power_dev` (tables expire after 7 days).

Alternative, a native venv (Apple Silicon, or with `brew install pkgconf openssl@3`): create it **outside the vault** (`uv venv --python 3.12 ~/.venvs/dagster-power`), `uv pip install -r app/requirements.txt`, then `./scripts/dev_power.sh dagster-explore-dev`.

### Tests
`python tests/test_power.py` runs offline: a synthetic NetCDF on the real grid, fake S3/GCS/BigQuery, the region mapping, BigQuery SQL parsing, a multi-partition run, and the schedule's partition keys.

## India Weather Explorer web app (`viz/`)
A FastAPI + MapLibre app on Cloud Run (`power-viz`) behind IAP, reading `nasa_power` read-only. Details: [viz/README.md](viz/README.md); plan: vault note 09.
1. Phase 0 (done): the `map_geo` asset and `terraform/viz.tf`, which creates the service account and BigQuery roles.
2. Build and push: `./scripts/build_and_push_viz.sh dagster-explore-dev us-central1`, then set `viz_image` in `terraform.tfvars`.
3. `terraform plan`: expect **3 to add** (`google_cloud_run_v2_service.viz`, `google_cloud_run_v2_service_iam_member.viz_iap_invoker`, and one `google_iap_web_cloud_run_service_iam_member.viz_access` per IAP member). Then `terraform apply`.
4. Open `terraform output viz_url` and sign in with an account in `iap_members`.

Local run against real data: `./scripts/dev_viz_docker.sh dagster-explore-dev`, then http://localhost:8080.

## Day-2 operations

| Task | Command |
|---|---|
| Deploy new code | `./scripts/build_and_push.sh …`, update `dagster_image`, `terraform apply` (VM is replaced, Cloud Run gets a new revision) |
| Daemon logs | `terraform output -raw daemon_logs_command \| sh` |
| SSH to daemon | `terraform output -raw daemon_ssh_command \| sh`, then `docker logs -f dagster-daemon` |
| Pause to save money | `gcloud compute instances stop dagster-daemon --zone us-central1-a` and `gcloud sql instances patch <instance> --activation-policy=NEVER` |
| Resume | `gcloud sql instances patch <instance> --activation-policy=ALWAYS` and `gcloud compute instances start …` |
| Rotate DB password | bump `db_password_version`, `terraform apply`, then restart the long-running processes: `gcloud compute instances reset dagster-daemon --zone …` and `gcloud run services update dagster-webserver --region … --update-labels=rotated=$(date +%s)` (new job executions read `latest` automatically) |
| Dagster upgrade | bump all pins in `requirements.txt` together, rebuild. If the release needs a schema migration, run `dagster instance migrate` once (e.g. via `gcloud run jobs execute dagster-run-worker --args=dagster,instance,migrate`) |

Pausing makes Terraform show drift on `activation_policy` and the VM status. Resume before the next apply, or expect Terraform to start them.

## Teardown
```bash
# terraform.tfvars: deletion_protection = false, force_destroy_buckets = true
terraform apply      # flips the protection flags
terraform destroy
```
Or delete the whole project, the only way to be sure nothing keeps billing. The PSA peering is intentionally *abandoned* on destroy and goes away with the VPC/project.

## Hardening backlog (after the smoke test works)
- [ ] **IAM database authentication** instead of the password (`cloudsql.iam_authentication` is already on). From a SQL session as `postgres`:
  ```sql
  -- after adding each SA as a CLOUD_IAM_SERVICE_ACCOUNT user (google_sql_user type)
  GRANT dagster TO "dagster-web@PROJECT.iam";      -- repeat for -daemon and -run
  ALTER ROLE "dagster-web@PROJECT.iam" SET role TO dagster;  -- objects stay owned by 'dagster'
  ```
  Then add `--auto-iam-authn` to the proxy in `docker-entrypoint.sh`, set `DAGSTER_PG_USER` per component, and drop the password secret.
- [ ] CI with **Workload Identity Federation** (GitHub OIDC → deployer SA with `artifactregistry.writer`, `run.developer`, `iam.serviceAccountUser` on the 3 runtime SAs).
- [ ] Org policies (`sql.restrictPublicIp`, `iam.disableServiceAccountKeyCreation`, `compute.vmExternalIpAccess`, domain-restricted sharing).
- [ ] Artifact Analysis vulnerability scanning; deploy only digests built by CI.
- [ ] A second `--read-only` webserver behind its own IAP policy for viewers.
- [ ] Periodic job that deletes old runs (event log growth).

## Troubleshooting
- **IAP service agent step fails during apply.** Terraform calls the Service Usage `generateServiceIdentity` API via `local-exec` (`gcloud` for the token + `curl`). Make sure `gcloud auth application-default login` was done, then re-apply. Manual equivalent: `gcloud components install beta && gcloud beta services identity create --service=iap.googleapis.com --project=<PROJECT_ID>`.
- **"Setting IAM permissions failed" when enabling IAP the first time.** Known first-time Cloud Run service agent issue. Re-run `terraform apply`.
- **Run stuck in *Starting*, then failed by run monitoring.** Check the job execution logs in Cloud Run. Usual causes: arm64 image, proxy can't reach the private IP (VPC egress), or the secret isn't readable.
- **`PermissionDenied` on `run.jobs.runWithOverrides` / `executions.get`.** Check the `…_run_launcher` custom role binding on the daemon SA. IAM changes can take a couple of minutes to propagate.
- **429 / ResourceExhausted launching runs.** Cloud Run Admin API run quota. The launcher retries for 300 s (`run_job_retry` in `dagster.yaml`). Lower `max_concurrent_runs` or request more quota.
- **Webserver cold start is slow.** Expected with `min_instance_count = 0`. Set it to 1 if it bothers you (always-on cost).

## Obsidian note
Obsidian ignores `.tf`/`.py` files, but `terraform init` downloads ~100 MB of provider binaries into `terraform/.terraform/`. If this vault syncs (iCloud / Obsidian Sync / Git), exclude that folder or run Terraform from a copy of `dagster-option-a/`. `.gitignore` already excludes `.terraform/`, state and `*.tfvars`.

## Validation
**Deployed and verified end-to-end on 2026-11-30** (project `dagster-explore-dev`, us-central1): UI behind IAP, daemons healthy, `explore_job` materialized both assets via a Cloud Run job execution, compute logs and IO outputs written to GCS.

Static checks before deploying: `terraform validate` against `hashicorp/google 8.12.0`; `dagster.yaml` validated against Dagster 1.13.31 schemas; `dagster definitions validate`; entrypoint signal/exit-code tests.

Issues found on the first real deploy (all fixed in this code):
| Symptom | Cause | Fix |
|---|---|---|
| `gcloud services identity: Invalid choice` | Command is beta-only | Call Service Usage `generateServiceIdentity` REST API via `curl` |
| 403 `serviceusage.googleapis.com` disabled | That call bills the project | Enable `serviceusage.googleapis.com`; retry loop for propagation |
| UI: `Empty Google Account OAuth client ID(s)/secret(s)` | No-org project; IAP needs a manual OAuth client | Step 6 (one-time console/gcloud setup) |
| Daemons "Never" heartbeat; `status=203/EXEC` | COS has no `/usr/bin/mkdir` | Bare executable names in the systemd unit; VM replaced when user-data changes |
| `Permission 'run.jobs.run' denied` | Overrides need `run.jobs.run` **and** `run.jobs.runWithOverrides` | Added `run.jobs.run` to the launcher role |
| 403 `storage.buckets.get` on compute-logs bucket | `GCSComputeLogManager` calls `bucket.exists()` | `roles/storage.legacyBucketReader` per bucket for web/run |
