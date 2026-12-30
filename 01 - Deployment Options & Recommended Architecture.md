---
tags: [gcp, dagster, architecture]
created: 2026-11-24
---

# Dagster on GCP — Deployment Options & Recommended Architecture

Back to [[00 - Dagster on GCP (Index)]]

## 1. What Dagster needs a home for

| Component | Job | Lifetime | Notes |
|---|---|---|---|
| `dagster-webserver` | UI + GraphQL API | Long-running, HTTP | Stateless (state lives in Postgres). OSS version has **no auth/RBAC**. |
| `dagster-daemon` | Schedules, sensors, run queue, backfills, declarative automation | Long-running, **non-HTTP** | Run **exactly one** instance. Never autoscale it. |
| Code location server(s) | gRPC server that loads your `Definitions` | Long-running, or a subprocess of webserver/daemon | Can be baked into the webserver/daemon image for small setups. |
| Run worker | Executes one run (ops/assets) | Ephemeral, one per run | Launched by the **run launcher**. Writes events **directly to Postgres**. |
| Instance storage | Runs, event logs, schedule/sensor state | Persistent | PostgreSQL (`dagster-postgres`). |
| Compute logs + IO manager data | stdout/stderr per step; asset outputs | Persistent | Object storage (`dagster-gcp`: GCS compute log manager, GCS IO manager). |

Key implication: **every** component that runs Dagster code (webserver, daemon, code servers, run workers) needs network access + credentials for Postgres.

## 2. Four ways to host it on GCP

### Option A — Lean serverless (recommended to start)

```mermaid
flowchart LR
  U[You / browser] -->|Google sign-in| IAP[IAP on Cloud Run]
  IAP --> W[Cloud Run service<br/>dagster-webserver<br/>min instances 0]
  D[Compute Engine e2-small<br/>dagster-daemon<br/>no external IP] -->|CloudRunRunLauncher| J[Cloud Run jobs<br/>run workers]
  W -->|Direct VPC egress| SQL[(Cloud SQL Postgres<br/>private IP)]
  D --> SQL
  J --> SQL
  J --> GCS[(Cloud Storage<br/>IO manager + compute logs)]
  W --> GCS
  AR[Artifact Registry] -.images.-> W & D & J
  SM[Secret Manager] -.secrets.-> W & D & J
```

| Dagster piece | GCP service | Why |
|---|---|---|
| Webserver | Cloud Run service, request-based billing, min instances 0, IAP enabled directly on the service | Scale-to-zero; IAP on Cloud Run is GA (Mar 2026) and needs no load balancer, at no added cost |
| Daemon | Compute Engine `e2-small` (Container-Optimized OS, runs the daemon container) | Cheapest always-on host; Cloud Run services aren't meant for non-HTTP singletons |
| Code | **Baked into the same image** as webserver/daemon/run worker (`python_module` / `python_file` in `workspace.yaml`) | Avoids separate gRPC code-server services (see gotcha below) |
| Run workers | Cloud Run jobs via `CloudRunRunLauncher` from `dagster-contrib-gcp` | Pay only while a run executes; isolation per run; tasks can run up to 24h |
| Storage | Cloud SQL for PostgreSQL (Enterprise edition, `db-f1-micro`/`db-g1-small`, zonal, private IP) | Managed Postgres for runs/events |
| Logs/IO | Cloud Storage buckets | `GCSComputeLogManager`, `GCSPickleIOManager` (or BigQuery IO manager) |

Alternative daemon host: **Cloud Run worker pool** (GA Apr 2026) — designed for always-on, non-HTTP background work and has no URL. Cleaner (no VM to patch) but costlier for an always-on singleton (see [[04 - Cost Best Practices & Estimates]]). Good thing to try in the exploration.

### Option B — GKE Autopilot + official Dagster Helm chart
- Webserver, daemon and one deployment per code location as pods; `K8sRunLauncher` creates one Kubernetes Job per run.
- Workload Identity Federation for GKE (no keys), Cloud SQL Auth Proxy sidecar, private cluster.
- Best "production-shaped" OSS setup: mature, officially supported launcher, easy per-code-location isolation, Spot pods for run workers.
- Costs more always-on compute and needs Kubernetes skills. One Autopilot/zonal cluster's management fee is covered by the GKE free tier credit.

### Option C — Dagster+ Hybrid
- Dagster runs the control plane (UI, metadata storage, auth/RBAC, alerting, branch deployments). You run a lightweight **agent** + code servers + run workers in your project — on GCP that means a GKE cluster (Kubernetes agent is Dagster's default recommendation).
- No Cloud SQL or webserver/daemon to operate; you get SSO/RBAC that OSS lacks.
- Trade-offs: subscription cost; event metadata and logs flow to Dagster+ unless you keep compute logs in your own bucket. Important to check for regulated data.

### Option D — Single VM with Docker Compose (smoke test only)
- Webserver + daemon + `DockerRunLauncher` on one VM, reached via IAP TCP tunnel. Cheapest "does it work" test, but doesn't teach you much about GCP services. Skip unless you just want to see Dagster running.

### Comparison

| | A: Lean serverless | B: GKE Autopilot | C: Dagster+ Hybrid | D: Single VM |
|---|---|---|---|---|
| Ops effort | Low–medium | Medium–high | Low | Low |
| Idle cost (approx.) | ~$25–35/mo | ~$60–75/mo | Agent pods + subscription | ~$15–25/mo |
| Auth/RBAC | IAP only (all-or-nothing) | IAP/Ingress only | Built-in SSO + RBAC | IAP tunnel |
| Run isolation | Cloud Run job per run | K8s Job per run | K8s Job per run | Container per run |
| Launcher maturity | Community (`dagster-contrib-gcp`) | Official (`dagster-k8s`) | Official | Official (`dagster-docker`) |
| What you learn about GCP | Cloud Run, IAP, VPC, Cloud SQL, IAM | GKE, WIF, Autopilot pricing | GKE, agent model | Very little |

## 3. Recommended phasing
1. **Phase 1 — Option A** in a dedicated project (e.g. `dagster-explore-dev`), one code location, a couple of GCS/BigQuery assets, one schedule and one sensor.
2. **Phase 2 — Option B** in the same project, same code. Compare cost (billing export), deploy effort, and run start latency.
3. **Phase 3 — Option C** trial if SSO/RBAC, alerting, or less ops matters more than subscription cost.

## 4. Gotchas to plan for
- **`CloudRunRunLauncher` is community-supported** (`dagster-contrib-gcp`), not part of core Dagster. Pin its version and read the source before trusting it for termination, retries and resource overrides.
- **Separate Cloud Run code-server services are awkward.** Cloud Run authenticates callers with Google-signed ID tokens, and as far as I know Dagster's gRPC client doesn't attach them. The public community Terraform demo works around this by granting `roles/run.invoker` to `allUsers` — don't copy that. Baking code into the image avoids the problem entirely.
- **Run workers write directly to Postgres.** The Cloud Run job needs Direct VPC egress + Cloud SQL client permissions just like the webserver.
- **Use `QueuedRunCoordinator`** so the daemon, not the webserver, launches runs. Then only the daemon's service account needs permission to execute Cloud Run jobs.
- **Scale-to-zero webserver = cold starts** (image pull + code loading). Fine for exploration; use min instances 1 if it gets annoying (costs more).
- **Cloud Run job tasks max out at 24 hours.** Very long backfills must be split into partitions.
- **Shared-core Cloud SQL (`db-f1-micro`, `db-g1-small`) isn't covered by the Cloud SQL SLA.** Fine for exploration, not for production.

## 5. Starter `dagster.yaml` sketch (Option A)

```yaml
run_coordinator:
  module: dagster._core.run_coordinator
  class: QueuedRunCoordinator
  config:
    max_concurrent_runs: 5          # also a cost guardrail

run_launcher:
  module: dagster_contrib_gcp.cloud_run.run_launcher
  class: CloudRunRunLauncher
  config:
    project: {env: GOOGLE_CLOUD_PROJECT}
    region: {env: GOOGLE_CLOUD_REGION}
    job_name_by_code_location:
      my_code_location: dagster-run-worker

storage:
  postgres:
    postgres_db:
      hostname: 127.0.0.1           # Cloud SQL Auth Proxy sidecar
      port: 5432
      db_name: dagster
      username: {env: DAGSTER_PG_USER}
      password: {env: DAGSTER_PG_PASSWORD}   # from Secret Manager; see security note on IAM DB auth

compute_logs:
  module: dagster_gcp.gcs.compute_log_manager
  class: GCSComputeLogManager
  config:
    bucket: {env: DAGSTER_COMPUTE_LOG_BUCKET}
    prefix: compute-logs

retention:                          # keeps the tick tables from growing forever
  schedule:
    purge_after_days: 30
  sensor:
    purge_after_days:
      skipped: 7
      failure: 30
      success: 30

telemetry:
  enabled: false
```

## Sources
- [Dagster docs — Deploying Dagster to GCP](https://docs.dagster.io/deployment/guides/gcp)
- [Dagster docs — GCP Cloud Run integration (community)](https://docs.dagster.io/integrations/libraries/gcp/cloud-run-launcher)
- [PyPI — dagster-contrib-gcp](https://pypi.org/project/dagster-contrib-gcp/)
- [GitHub — timchap/dagster-gcp-demo](https://github.com/timchap/dagster-gcp-demo)
- [Dagster docs — Dagster+ Hybrid](https://docs.dagster.io/dagster-plus/deployment/hybrid)
- [Dagster docs — Kubernetes agent setup](https://docs.dagster.io/deployment/dagster-plus/hybrid/kubernetes/setup)
- [Google Cloud blog — IAP integration with Cloud Run (GA)](https://cloud.google.com/blog/products/serverless/iap-integration-with-cloud-run)
- [Cloud Run docs — What is Cloud Run (services, jobs, worker pools)](https://docs.cloud.google.com/run/docs/overview/what-is-cloud-run)
- [Cloud SQL pricing (SLA note on shared-core)](https://cloud.google.com/sql/docs/postgres/pricing)
