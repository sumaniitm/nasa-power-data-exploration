---
tags: [gcp, aws, dagster, option-a, comparison]
created: 2026-11-30
status: deployed
---

# Option A — Resources Commissioned & AWS Equivalents

Back to [[00 - Dagster on GCP (Index)]] · Code in [[dagster-option-a/README|dagster-option-a]]

Deployed 2026-11-30 to project `dagster-explore-dev` (`us-central1`) and verified end to end (`explore_job` succeeded through a Cloud Run job, with outputs in GCS).

## 1. Inventory at a glance

| Bucket | Count | How |
|---|---|---|
| Terraform-managed resources | **59** | 51 in phase 1 (incl. the later `serviceusage` API), 5 in phase 2, 3 bucket-reader bindings added during the fix-up |
| Manual one-time settings | 3 | OAuth consent screen (External + test user), OAuth client `dagster-iap`, project-level IAP OAuth settings |
| Per-run, ephemeral | 1 per run | Cloud Run job **execution** of `dagster-run-worker` |

Instance-level names: Cloud SQL `dagster-pg-8997`, VM `dagster-daemon`, service `dagster-webserver`, job `dagster-run-worker`, buckets `dagster-explore-dev-dagster-io` / `-compute-logs`, Artifact Registry repo `dagster`, secret `dagster-pg-password`.

## 2. Resource-by-resource mapping

### Account, APIs, governance
| GCP (what we created) | Purpose here | AWS equivalent | Key difference |
|---|---|---|---|
| Project `dagster-explore-dev` | Isolation + billing boundary | AWS account (under an Organizations OU) | GCP projects are lightweight and quick to create and delete. AWS accounts are heavier. |
| 15 × `google_project_service` (APIs) | Turn on Run, SQL, IAP, etc. | *None.* AWS services are always on. SCPs are the way to *restrict* them | On GCP you opt in to each service; on AWS you deny the ones you don't want |
| Org policies (backlog, not applied) | Guardrails | Service Control Policies (SCPs) | Similar idea |
| `default_labels` (app/env/managed-by) | Cost attribution | Provider `default_tags` + cost allocation tags | AWS tags must be activated for billing reports |
| Billing budget (optional, not set) | Spend alerts | AWS Budgets | Both alert only; neither caps spend |

### Networking
| GCP | Purpose here | AWS equivalent | Key difference |
|---|---|---|---|
| VPC `dagster-vpc` (custom mode) | Private network | VPC | A **GCP VPC is global** and its subnets are regional. An **AWS VPC is regional** and its subnets sit in one AZ. |
| Subnet `dagster-us-central1` with **Private Google Access** | Lets a VM with no public IP reach Google APIs | Private subnet + **VPC endpoints**: Gateway endpoint for S3; Interface endpoints for ECR (api + dkr), Secrets Manager, CloudWatch Logs, ECS, STS | PGA is one free checkbox. Interface endpoints are billed per endpoint per AZ (≈ $7/month each). Many teams use a NAT gateway instead (≈ $33/month + per-GB). |
| Firewall rule `dagster-allow-iap-ssh` (tag-based, VPC-level) | SSH only from IAP | Security group (attached to an instance or ENI, stateful) | GCP rules target network tags or service accounts across the VPC; AWS SGs attach to ENIs |
| IAP TCP forwarding (`--tunnel-through-iap`) | SSH without a public IP | **SSM Session Manager** (or EC2 Instance Connect Endpoint) | Session Manager needs no inbound port at all; IAP needs the 35.235.240.0/20 rule |
| Global address `dagster-psa` + `servicenetworking` peering | Private IP for Cloud SQL | *Not needed.* RDS sits in a **DB subnet group** inside your VPC | Cloud SQL runs in a Google-managed VPC reached over peering; RDS ENIs live in your own subnets |
| Cloud Run **Direct VPC egress** | Serverless → private DB | Fargate `awsvpc` networking (every task gets an ENI in your subnet) | Equivalent outcome; native on Fargate |

### Database & secrets
| GCP | Purpose here | AWS equivalent | Key difference |
|---|---|---|---|
| Cloud SQL Postgres 17, Enterprise, `db-f1-micro`, zonal, PITR, deletion protection | Dagster run/event storage | **RDS for PostgreSQL** `db.t4g.micro`, Single-AZ, automated backups + PITR, deletion protection | Very close. Shared-core Cloud SQL has no SLA; burstable RDS does. |
| `connector_enforcement = REQUIRED` + **Cloud SQL Auth Proxy** (in the image) | Every connection IAM-authorized + TLS | **Security group** (network) + `rds.force_ssl` + optional **IAM DB auth** (`rds-db:connect`); **RDS Proxy** if you want a managed proxy | AWS has no free "IAM-authorized tunnel" like the Auth Proxy; IAM DB auth uses short-lived tokens instead. RDS Proxy is billed per vCPU of the DB. |
| `cloudsql.iam_authentication = on` flag | Ready for IAM DB users | RDS **IAM database authentication** | Same concept |
| `google_sql_database` / `google_sql_user` (write-only password) | App DB + user | `aws_db_instance` with `manage_master_user_password` (RDS stores and rotates it in Secrets Manager) | AWS can own the password lifecycle for you |
| Secret Manager `dagster-pg-password` (regional replica) | DB password | **AWS Secrets Manager** (or SSM Parameter Store SecureString) | Secrets Manager has built-in rotation Lambdas; Parameter Store standard tier is free |
| Secret injected as Cloud Run env (`secret_key_ref`) | No secrets in images | ECS task definition `secrets` (`valueFrom` ARN) | Same pattern |

### Storage & images
| GCP | Purpose here | AWS equivalent | Key difference |
|---|---|---|---|
| GCS buckets `…-io`, `…-compute-logs` | IO manager outputs, step stdout/stderr | **S3** buckets | — |
| Uniform bucket-level access | No object ACLs | S3 **Object Ownership = Bucket owner enforced** (ACLs disabled) | — |
| Public access prevention = enforced | Never public | S3 **Block Public Access** | — |
| Soft delete off + lifecycle delete (30d / 14d) | Cost control | Versioning off + **lifecycle expiration** rules | GCS soft delete is on by default and billed; S3 has no default equivalent |
| Artifact Registry `dagster` + cleanup policies | Docker images | **ECR** repository + **lifecycle policy** | — |
| Artifact Analysis (backlog) | Vulnerability scanning | ECR scanning (basic, or enhanced with Inspector) | — |
| `docker-credential-gcr` on the VM | Registry auth | `amazon-ecr-credential-helper` | — |

### Identity & access
| GCP | Purpose here | AWS equivalent | Key difference |
|---|---|---|---|
| Service accounts `dagster-web`, `-daemon`, `-run` | One identity per component, no keys | **IAM roles**: ECS **task roles** (web, run), EC2 **instance profile** (daemon) | Neither creates long-lived keys by default |
| Custom roles `dagster_run_launcher`, `dagster_run_terminator` | Least-privilege Cloud Run job control | Customer-managed IAM **policies** (`ecs:RunTask`, `ecs:DescribeTasks`, `ecs:StopTask`, `ecs:TagResource`) | AWS policies name resource ARNs inline; GCP binds a role at a scope |
| `roles/iam.serviceAccountUser` (daemon → run SA) | Launch job as the run identity | **`iam:PassRole`** on the task role and execution role | Same idea |
| Conditional `roles/cloudsql.client` (one instance only) | Limit DB access | Policy `Resource` = the specific DB ARN (for IAM auth) + SG rules | — |
| Bucket-level IAM (`objectViewer`, `objectAdmin`, `legacyBucketReader`) | Scoped GCS access | S3 bucket policy and/or identity policy with bucket ARNs (`s3:GetObject`, `s3:PutObject`, `s3:ListBucket`, `s3:GetBucketLocation`) | Same lesson on both: bucket-level calls (`buckets.get` ≈ `ListBucket`/`GetBucketLocation`) are separate from object permissions |
| Secret-level IAM (`secretAccessor`) | Per-secret read | Secrets Manager resource policy or identity policy on the secret ARN (+ KMS decrypt if using a CMK) | — |
| Workload Identity Federation for CI (backlog) | Keyless GitHub deploys | IAM **OIDC identity provider** for GitHub + role trust policy | Near-identical |

### Compute (the Dagster components)
| Dagster piece | GCP (what we ran) | AWS equivalent | Key difference |
|---|---|---|---|
| Webserver | **Cloud Run service** `dagster-webserver`, min 0 / max 2, request-based billing | **ECS service on Fargate** (desired count ≥ 1) behind an **ALB** | **Scale-to-zero has no direct AWS equivalent for this.** Fargate runs at least one task (≈ $15–30/month at 0.5–1 vCPU), and the ALB adds ≈ $16+/month. Lambda can scale to zero but is a poor fit for the long-lived UI and websockets. |
| UI authentication | **IAP on Cloud Run** (free, no load balancer) + Google OAuth client | **ALB listener `authenticate-oidc` / `authenticate-cognito`** action with a Cognito user pool or your IdP; or AWS Verified Access | GCP's identity proxy is free and needs no LB. On AWS the ALB is required, and Verified Access is priced per app-hour. |
| IAP service agent `run.invoker` | IAP may call the service | *N/A.* ALB → target group → SG rule | — |
| Run worker | **Cloud Run job** `dagster-run-worker`, one execution per run, retries 0 | **ECS `RunTask` on Fargate**, one task per run | **AWS has the official launcher** (`dagster-aws` `EcsRunLauncher`); GCP's `CloudRunRunLauncher` is community-maintained |
| Daemon | **Compute Engine `e2-small`**, Container-Optimized OS, Shielded VM, OS Login, no public IP, cloud-init + systemd | **EC2 `t3.small`** (Bottlerocket or Amazon Linux 2023), no public IP, IMDSv2, SSM agent, **user data**; or more commonly an **ECS Fargate service with desired count 1** | Shielded VM ≈ NitroTPM + UEFI Secure Boot. On AWS, people usually run the daemon as an ECS service rather than a VM. |
| Container logs/metrics | COS logging agent → **Cloud Logging / Monitoring** | `awslogs` driver / CloudWatch agent → **CloudWatch Logs / Metrics** | — |

### Manual one-time items
| GCP | AWS equivalent |
|---|---|
| Google Auth Platform consent screen (External, test users) | Cognito user pool + hosted UI branding, or an IdP app registration |
| OAuth client `dagster-iap` (redirect URI to `iap.googleapis.com`) | Cognito app client / IdP OIDC client with the ALB callback URL `https://<alb-dns>/oauth2/idpresponse` |
| `gcloud iap settings set` (attach client to IAP) | ALB listener rule's `authenticate-*` configuration |

### Tooling
| GCP | AWS equivalent |
|---|---|
| Terraform `hashicorp/google` 8.x | `hashicorp/aws` |
| GCS backend for state | S3 backend with native lock file (`use_lockfile`, Terraform ≥ 1.10; DynamoDB locking no longer required) |
| `gcloud` + ADC | `aws` CLI + SSO / profiles |

## 3. Dagster config: GCP vs AWS

| `dagster.yaml` / code | GCP (ours) | AWS |
|---|---|---|
| Run launcher | `dagster_contrib_gcp.cloud_run.run_launcher.CloudRunRunLauncher` | `dagster_aws.ecs.EcsRunLauncher` |
| Run storage | `dagster_postgres` → Cloud SQL via Auth Proxy | `dagster_postgres` → RDS endpoint |
| Compute logs | `dagster_gcp.gcs.compute_log_manager.GCSComputeLogManager` | `dagster_aws.s3.compute_log_manager.S3ComputeLogManager` |
| IO manager | `dagster_gcp.GCSPickleIOManager` | `dagster_aws.s3.S3PickleIOManager` |
| Run coordinator | `QueuedRunCoordinator` | same |

## 4. Takeaways
- **GCP was cheaper and simpler for a mostly idle, single-user deployment.** The UI scales to zero, IAP is free with no load balancer, and Private Google Access removes the need for NAT or endpoints. On AWS the always-on floor is an ALB plus at least one Fargate task (or an EC2 instance) plus RDS, and usually a NAT gateway or a set of interface endpoints.
- **AWS has the more mature Dagster integration.** `EcsRunLauncher` is official; the Cloud Run launcher is community-maintained, and it took two permission fixes here (`run.jobs.run`, `storage.buckets.get`) to get working.
- **The security model carries over cleanly:** one identity per component, no keys, a private-only database, secrets injected at runtime, and an identity-aware front door. The main conceptual shift is GCP's *role bound at a scope* versus AWS's *policy listing resource ARNs*.
- **Networking differs the most:** a global VPC with a peered Cloud SQL network on GCP, versus a regional VPC with RDS directly in your own subnets on AWS.

AWS prices quoted are approximate us-east-1 on-demand list prices. Check the AWS Pricing Calculator before comparing for real.
