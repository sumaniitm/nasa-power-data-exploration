---
tags: [gcp, dagster, security]
created: 2026-11-24
---

# Dagster on GCP — Security Best Practices

Back to [[00 - Dagster on GCP (Index)]] · Services in [[02 - Services and APIs]]

## 0. The one Dagster-specific risk to remember
**Open-source `dagster-webserver` has no authentication or authorization.** Anyone who can reach it can launch, cancel and wipe runs, and read every asset's metadata and logs. Everything below assumes it's **never** reachable without an identity check.
- Put **IAP directly on the Cloud Run service** (GA since Mar 2026, no load balancer needed) and grant `roles/iap.httpsResourceAccessor` to named users or a Google group.
- IAP is all-or-nothing. For "viewers" vs "operators", run a second webserver with `dagster-webserver --read-only` behind its own IAP policy. Fine-grained RBAC is a Dagster+ feature.
- Turn off unauthenticated invocation on every other Cloud Run resource. **Never** grant `roles/run.invoker` to `allUsers` (some public demos do this for code-server services).

## 1. Project & org structure
- Use a **dedicated project** for the exploration (`dagster-explore-dev`). Deleting it at the end removes everything.
- If you have an organization, put it under a sandbox folder and apply these **org policy constraints**:
  - `iam.disableServiceAccountKeyCreation` — no long-lived SA keys
  - `iam.automaticIamGrantsForDefaultServiceAccounts` — stop the default compute SA getting Editor
  - `sql.restrictPublicIp` — Cloud SQL can't get a public IP
  - `compute.vmExternalIpAccess` — no external IPs on VMs
  - `run.allowedIngress` — restrict Cloud Run ingress settings
  - `iam.allowedPolicyMemberDomains` (domain-restricted sharing) — blocks `allUsers`/external principals
  - `gcp.resourceLocations` — keep resources in your chosen region(s)

## 2. Identity & access
- **One service account per component** (web, daemon, run worker, deployer). Roles are listed in [[02 - Services and APIs#4. Service accounts (one per component)]].
- Grant roles at the **resource** level (bucket, secret, dataset, Cloud Run job) rather than project level wherever IAM allows it.
- **No service account keys.** Runtime SAs are attached to Cloud Run/VM. CI uses **Workload Identity Federation** (GitHub OIDC → STS → impersonate `sa-dagster-deployer`), restricted with an attribute condition on your repo and branch.
- Humans: use groups, not individual bindings. Use `roles/run.developer`/`roles/cloudsql.viewer` rather than Owner/Editor for day-to-day work. Keep Owner for break-glass.
- Use **`QueuedRunCoordinator`** so only the daemon SA can execute Cloud Run jobs. The webserver SA stays read-mostly.

## 3. Network
- One custom VPC + one regional subnet. Don't use the `default` network (it has permissive firewall rules).
- **Cloud SQL: private IP only** (`--no-assign-ip`) via Private Services Access.
- **Cloud Run → VPC: Direct VPC egress** (no Serverless VPC Access connector to run or pay for). Route only private ranges through the VPC unless you need NAT.
- **Daemon VM:** no external IP, Shielded VM, Container-Optimized OS, **OS Login** enabled. SSH only via IAP TCP forwarding. The only ingress firewall rule allows `35.235.240.0/20` (IAP's range) on port 22.
- Enable **Private Google Access** on the subnet so the VM can reach Google APIs without an external IP.
- Add **Cloud NAT** only if run workers must reach the internet from a static IP (e.g. allow-listed SaaS APIs).
- Webserver ingress: `all` is required for browser access through IAP on the `run.app` URL. Run workers (jobs) have no ingress.

## 4. Database (Cloud SQL for PostgreSQL)
- Connect through the **Cloud SQL Auth Proxy** (sidecar container on Cloud Run service/job; container alongside the daemon on the VM) with `--private-ip`. It provides IAM-authorized, TLS 1.3-encrypted connections without managing certificates.
- Prefer **IAM database authentication** (`cloudsql.iam_authentication=on` flag; proxy with `--auto-iam-authn`). Each component's SA is its own DB user, so there's no password to leak or rotate. If you start with a built-in user, keep its password in Secret Manager and plan to switch.
- Least-privilege DB grants: a `dagster` database owned by a role with rights only on that database. No `cloudsqlsuperuser` for app users.
- Turn on **automated backups + point-in-time recovery**, and **deletion protection**.
- Enforce SSL/connectors only (`require connectors` / `ssl-mode`) so nothing can connect bypassing the proxy.
- Note: IAM DB authentication doesn't work through the proxy when context-aware access is also enforced.

## 5. Secrets
- All secrets in **Secret Manager**, referenced from Cloud Run as env vars or mounted volumes **pinned to a version** (or `latest` if you accept auto-rollout). Grant `secretAccessor` **per secret, per SA**.
- In `dagster.yaml` / resources, read secrets via `{env: ...}` / `EnvVar(...)`. Never hard-code them in YAML, images or Git.
- Don't print secrets in ops. Compute logs (stdout/stderr) go to GCS and are visible in the UI.

## 6. Container images & supply chain
- One **Artifact Registry** Docker repo in the same region. Enable **vulnerability scanning**.
- Minimal base image (`python:3.x-slim` or distroless), **non-root user**, pinned `dagster-*` versions, lock file (`uv.lock`).
- Deploy by **image digest**, not mutable tags.
- Optional later: Binary Authorization to only allow images built by your CI.

## 7. Data protection
- GCS buckets: **uniform bucket-level access**, **public access prevention enforced**, separate buckets for IO-manager data and compute logs (logs may contain sensitive output). Use object versioning only where you need it (it adds storage cost).
- Encryption at rest is on by default (Google-managed keys). Use **CMEK** (Cloud KMS) only if a policy requires it. It adds key management and cost.
- Set retention/lifecycle rules so old compute logs and intermediate outputs don't stick around forever.
- Disable Dagster telemetry (`telemetry: enabled: false`) if your policy requires it.

## 8. Logging, audit & detection
- Admin Activity audit logs are always on. Enable **Data Access audit logs** selectively (e.g. Secret Manager, Cloud SQL), because they add log volume and cost.
- Alerts: failed IAP auth spikes, new IAM bindings on the project, Cloud SQL public IP added, SA key created (should be blocked anyway).
- Turn on **Security Command Center** (Standard tier) for misconfiguration findings.

## 9. Option-specific notes
- **GKE (Option B):** Autopilot (hardened by default), private nodes, **Workload Identity Federation for GKE** mapping each Dagster K8s SA to a GCP SA, Cloud SQL Auth Proxy sidecar, NetworkPolicies, and Dagster webserver exposed only through IAP-enabled Ingress or `kubectl port-forward`.
- **Dagster+ Hybrid (Option C):** the agent makes outbound-only connections to Dagster+. Your code and data stay in your project, but event metadata and (by default) logs are sent to Dagster+. Keep compute logs in your own GCS bucket, and review what metadata your assets emit if data is regulated.

## Security checklist
- [ ] Dedicated project + org policies applied
- [ ] IAP on webserver; no `allUsers` invokers anywhere
- [ ] 4 service accounts, resource-scoped roles, no keys; CI via WIF
- [ ] Custom VPC, Cloud SQL private IP only, VM without external IP, IAP-only SSH
- [ ] Auth Proxy + IAM DB auth; backups, PITR, deletion protection
- [ ] Secrets in Secret Manager, per-secret IAM
- [ ] Non-root pinned images, vulnerability scanning, deploy by digest
- [ ] Buckets: UBLA + public access prevention + lifecycle
- [ ] Audit log alerts + Security Command Center

## Sources
- [IAP for Cloud Run](https://docs.cloud.google.com/iap/docs/enabling-cloud-run)
- [Google Cloud blog — IAP integration with Cloud Run (GA)](https://cloud.google.com/blog/products/serverless/iap-integration-with-cloud-run)
- [About the Cloud SQL Auth Proxy](https://cloud.google.com/sql/docs/postgres/sql-proxy)
- [Cloud SQL Auth Proxy README](https://github.com/GoogleCloudPlatform/cloud-sql-proxy)
- [Google Developer forums — Cloud Run → Cloud SQL production connection options](https://discuss.google.dev/t/connection-types-from-cloud-run-to-managed-cloud-sql-what-is-the-best-option-for-production-use/135768)
- [Dagster docs — Dagster+ Hybrid](https://docs.dagster.io/dagster-plus/deployment/hybrid)
