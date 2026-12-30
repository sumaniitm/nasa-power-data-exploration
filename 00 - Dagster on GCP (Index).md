---
tags: [gcp, dagster, exploration, index]
created: 2026-11-24
status: research
---

# Dagster on GCP — Index

Goal: run a first Dagster deployment on Google Cloud and understand the **services needed**, plus **security** and **cost** best practices before building anything.

## Notes in this set
1. [[01 - Deployment Options & Recommended Architecture]] — what Dagster needs, four ways to host it on GCP, and the recommended starting architecture
2. [[02 - Services and APIs]] — every GCP service/API involved, what it does for Dagster, and the `gcloud services enable` list
3. [[03 - Security Best Practices]] — identity, network, database, secrets, images, data, org policies
4. [[04 - Cost Best Practices & Estimates]] — pricing levers, a monthly estimate for the starter setup, and cost hygiene

## Implementation
- [[dagster-option-a/README|Option A — Terraform + sample Dagster app]] (`dagster-option-a/`)
- [[05 - Option A Resources & AWS Equivalents]] — what was commissioned (59 Terraform resources + 3 manual settings) and the AWS equivalent of each
- [[06 - NASA POWER India Pipeline Design]] — India temperature & rainfall pipeline: Dagster → GCS Parquet → BigQuery (2010 → today) — **deployed 2026-12-07**
  - [[dagster-option-a/PIPELINE_DETAILS|PIPELINE_DETAILS]] — end-to-end flow of the Dagster pipeline: every asset, job, schedule and sensor, storage layout, re-runs, failure modes
- [[07 - BigQuery Learning Exercises (India Temperature & Rainfall)]] — 15 hands-on BigQuery exercises building towards year and month trend charts, maps and a Looker Studio dashboard
- [[08 - Data Studio Dashboard (BigQuery Custom Queries)]] — five-page Data Studio (formerly Looker Studio) report on 7 BigQuery custom queries: year and month trends, monsoon, maps, extremes
- [[09 - India Weather Explorer App Plan]] — phased plan for a FastAPI + MapLibre app on Cloud Run (behind IAP): India map, metric by region, then region or state / year / month / week drill-down

## TL;DR recommendation
- **Start with "Option A — Lean serverless"**: Dagster webserver on **Cloud Run** (protected by **IAP**, scale-to-zero), daemon on a tiny **Compute Engine** VM, each run as a **Cloud Run job**, metadata in **Cloud SQL for PostgreSQL** (private IP), IO/compute logs in **Cloud Storage**, images in **Artifact Registry**, secrets in **Secret Manager**.
- Expected idle-ish cost for exploration: **~$25–35/month** in `us-central1`, close to **$3/month** when the VM and Cloud SQL are stopped (see [[04 - Cost Best Practices & Estimates]]).
- Biggest security point: **open-source Dagster's webserver has no built-in authentication or RBAC** — never expose it without IAP (or equivalent) in front.
- Phase 2: repeat on **GKE Autopilot + the official Helm chart** to compare ops effort and cost. Phase 3: evaluate **Dagster+ Hybrid** (managed control plane, compute stays in your project).

## Context worth knowing (as of Nov 2026)
- Prefect announced it is acquiring Dagster Labs (13 Jul 2026). Both companies say Dagster OSS and Dagster+ keep their names, open-source license, roadmap and pricing. A dated closing announcement was not found as of early Nov 2026 — worth re-checking before committing to Dagster+.
- Dagster docs list **1.12.x** as the latest line at the time of writing — pin exact versions in images.
- All prices quoted in these notes are **on-demand, USD, `us-central1`**, taken from Google's pricing pages or third-party price trackers in Nov 2026. Verify in the [Pricing Calculator](https://cloud.google.com/products/calculator) before relying on them, and check your region's tier if you deploy to `asia-south1` (Mumbai).

## Open questions to answer during the hands-on
- [ ] Does `dagster-contrib-gcp`'s `CloudRunRunLauncher` (community-supported) handle run termination and per-run resource overrides well enough?
- [ ] Is a Cloud Run worker pool a better daemon host than a VM once costs are measured?
- [ ] What's the real cold-start time of the webserver at scale-to-zero?
- [ ] How fast does the Postgres event log grow for a realistic asset graph?
