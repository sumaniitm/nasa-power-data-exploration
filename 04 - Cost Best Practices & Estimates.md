---
tags: [gcp, dagster, cost, finops]
created: 2026-11-24
---

# Dagster on GCP — Cost Best Practices & Estimates

Back to [[00 - Dagster on GCP (Index)]]

> Prices: on-demand USD, `us-central1`, Nov 2026, from Google pricing pages and third-party price trackers. Lines marked ≈ are my approximations — confirm in the [Pricing Calculator](https://cloud.google.com/products/calculator). New accounts get **$300 free trial credit**.

## 1. Unit prices that matter

| Service | Price point | Free tier / note |
|---|---|---|
| Cloud Run (jobs, instance-based billing) | $0.000018 / vCPU-second, $0.000002 / GiB-second | Billed per 100 ms of use |
| Cloud Run services (request-based billing) | Billed only while handling requests | 180,000 vCPU-s, 360,000 GiB-s and 2M requests free per month, per billing account |
| Cloud SQL Postgres Enterprise `db-f1-micro` (shared core, 0.6 GB) | ≈ $8 / month compute | No SLA on shared-core |
| Cloud SQL `db-g1-small` (1.7 GB) | ≈ $26 / month | No SLA on shared-core |
| Cloud SQL `db-standard-1` (1 vCPU, 3.75 GB) | ≈ $49 / month | HA (regional) roughly doubles compute |
| Cloud SQL storage (SSD) | ≈ $0.17 / GB-month | Storage can grow automatically but **never shrinks** |
| Cloud SQL idle public IPv4 | $0.01 / hour | Another reason for private IP only |
| GKE cluster management fee | $0.10 / cluster-hour | $74.40/month free credit = one zonal or Autopilot cluster |
| GKE Autopilot pods | $0.0445 / vCPU-hour, $0.0049225 / GiB-hour | Spot: $0.0133 / vCPU-hour |
| Compute Engine `e2-small` | ≈ $12–13 / month + disk | One `e2-micro` is in the Always Free tier in some US regions (1 GB RAM is tight for the daemon) |
| IAP on Cloud Run | No added cost, no load balancer | Saves ≈ $18+/month vs a load balancer |
| Cloud Logging ingestion | ≈ 50 GiB free per project per month, then ≈ $0.50/GiB | Dagster debug logs add up fast |

## 2. Monthly estimate — Option A, light exploration

Assumptions: webserver used a few hours a week; 4 runs/day × 10 min × 1 vCPU/2 GiB; 10 GB DB; small buckets.

| Item | Calculation | ≈ $/month |
|---|---|---|
| Cloud SQL `db-f1-micro` + 10 GB SSD + backups | 8 + 1.7 + ~1 | ~11 |
| Daemon VM `e2-small` + 10 GB balanced disk | | ~13–14 |
| Webserver (Cloud Run, min 0, request-based) | mostly within free tier | 0–3 |
| Run workers (Cloud Run jobs) | 72,000 vCPU-s × $0.000018 + 144,000 GiB-s × $0.000002 | ~1.6 |
| GCS, Artifact Registry, Secret Manager, Logging | small volumes; AR cleanup policy on | 1–3 |
| **Total** | | **~$25–35** |
| Paused (VM + Cloud SQL stopped) | disks, DB storage, images remain | **~$3** |

Daemon-host comparison (always-on, 730 h ≈ 2,628,000 s):
- `e2-small` VM: ≈ $13/month
- Cloud Run worker pool, 1 vCPU / 2 GiB, assuming the instance-based rates above: 2,628,000 × (0.000018 + 2 × 0.000002) ≈ **$58/month** (verify worker-pool pricing and minimum sizes)
- GKE Autopilot pod 0.5 vCPU / 1 GiB: ≈ $16.2 + $3.6 ≈ **$20/month**

Option B rough idle: webserver (0.5 vCPU/1 GiB ≈ $20) + daemon (≈ $20) + code server (0.25/0.5 ≈ $10) + Cloud SQL (~$11) ≈ **$60–75/month**, plus run pods (use Spot). The cluster fee is covered by the free credit for one cluster.

## 3. Best practices

### Guardrails first
- Create a **billing budget** for the project (e.g. $50) with alerts at 50/90/100%. Budgets **alert, they don't cap**. For a hard stop, wire the budget's Pub/Sub notification to a function that disables billing (this destroys running resources, so only use it for sandboxes).
- Enable **billing export to BigQuery** from day one. It's the only way to compare Option A vs B honestly.
- **Label everything**: `app=dagster`, `env=explore`, `component=web|daemon|run|db`. Pass labels to Cloud Run jobs so per-run cost is visible.

### Placement
- Keep everything in **one region**. Same-region traffic between Google services is generally free. Cross-region and internet egress aren't.
- `us-central1` is among the cheapest regions. If you need `asia-south1` (Mumbai) for latency or residency, check its pricing tier on each service's page first.

### Cloud SQL (usually the biggest fixed cost)
- Start with `db-f1-micro`/`db-g1-small`, **zonal** (no HA) for exploration.
- Start storage at 10 GB. Auto-increase can't be undone.
- **Stop the instance** (activation policy `NEVER`) when you're not exploring. You only pay storage then.
- Keep backup retention modest (7 days) for the sandbox.
- Control Dagster metadata growth: `retention:` settings for schedule/sensor ticks, and a periodic job that deletes old runs (event logs dominate DB size). Avoid logging huge payloads as asset metadata.

### Cloud Run
- Webserver: **min instances 0**, request-based billing, 1 vCPU/2 GiB is plenty. Set a max-instances cap (e.g. 2).
- Run workers: right-size CPU/memory per code location job; set **task timeout**; keep Cloud Run **job retries at 0** and let Dagster's run/op retry policies decide, to avoid paying twice for the same failure.
- `QueuedRunCoordinator.max_concurrent_runs` (and tag concurrency limits) cap parallel spend from big backfills.
- Use **Direct VPC egress**, not a Serverless VPC Access connector (the connector bills its own VMs).

### Compute Engine / GKE
- Daemon VM: smallest shape that's stable; consider an **instance schedule** to stop it overnight (schedules/sensors pause while it's off).
- GKE (Phase 2): Autopilot with accurate pod requests (you pay for requests, not usage); **Spot pods for run workers** with Dagster retries; one cluster only, so the free credit covers the fee.
- Committed use discounts aren't worth it for exploration. Revisit only for a steady production footprint.

### Storage, images, logs
- GCS: Standard class, **lifecycle rules** (e.g. delete compute logs after 30 days, intermediates after 7–14 days). Avoid object versioning on scratch buckets.
- Artifact Registry: **cleanup policies** (keep the last N images per package, delete untagged after a few days).
- Logging: set Dagster/Python log level to INFO, add **exclusion filters** for noisy health checks, keep the default 30-day retention. Compute logs already go to GCS, so don't double-store giant stdout in Cloud Logging.
- Avoid enabling Data Access audit logs project-wide.

### Clean up
- Everything in Terraform (or at least a scripted `gcloud` teardown). At the end of the exploration, **delete the project**. That's the only way to be sure nothing keeps billing.

## Cost checklist
- [ ] Budget + alerts, billing export to BigQuery
- [ ] Labels on every resource and Cloud Run job
- [ ] Single region
- [ ] Cloud SQL smallest tier, zonal, 10 GB, stopped when idle
- [ ] Webserver min 0, job retries 0, concurrency caps
- [ ] Lifecycle rules on buckets, AR cleanup policies, log exclusions
- [ ] Teardown script / project deletion date in calendar

## Sources
- [Cloud Run pricing](https://cloud.google.com/run/pricing)
- [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing)
- [Cloud SQL pricing](https://cloud.google.com/sql/pricing)
- [Bytebase — Cloud SQL price tracker](https://www.bytebase.com/dbcost/cloudsql-pricing/)
- [Cloud Run worker pools cost optimization](https://docs.cloud.google.com/run/docs/configuring/workerpools/workerpools-cost-optimization)
- [Google Cloud blog — IAP on Cloud Run at no added cost](https://cloud.google.com/blog/products/serverless/iap-integration-with-cloud-run)
