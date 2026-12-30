---
tags: [gcp, dagster, bigquery, nasa-power, design]
created: 2026-12-01
updated: 2026-12-07
status: deployed (2026-12-07)
---

# NASA POWER → India temperature & rainfall pipeline (Dagster + GCS + BigQuery)

Back to [[00 - Dagster on GCP (Index)]] · Runs on [[dagster-option-a/README|Option A]] (see its "NASA POWER pipeline" section for deploy steps) · Source inventory: [[dagster-option-a/power_inventory|power_inventory]]

## 1. Goals and scope (decided 2026-12-01)
1. **Temperature** variation over the years on a whole-India grid, aggregatable to **North / South / East / West / Central**.
2. **Rainfall (precipitation)** variation, same grid and regions.
3. Learn **BigQuery** along the way.

- **Years:** 2010-01-01 → today (rolling).
- **Regions:** state-based. North-East states → **East**; Madhya Pradesh and Chhattisgarh → **Central**.
- **Storage:** India-only **Parquet** in GCS for 2010 → today, plus **raw global NetCDF for a rolling 90 days**. Older originals stay on AWS (public, free).
- **Out of scope:** cloud and soil properties. Clouds would need CERES SYN1deg, a second 1° grid running months behind.

## 2. Source facts that shape the design
From [[dagster-option-a/power_inventory|the inventory]] of `s3://power-datastore/v10/daily/`:

| Source (file suffix) | Grid | Coverage | Size/file | Use |
|---|---|---|---|---|
| `merra2_lst` | 0.5° × 0.625° (361 × 576) | 1981 → about 1 month behind today | ~12 MB | **Primary** |
| `geosit_lst` | same | 2024-01-15 → 1–3 days behind today | ~12 MB | **Fallback** for days MERRA-2 hasn't reached |
| `*_utc`, `syn1deg`, `flashflux`, `srb` | various | — | — | not used |

- Files are named `power_10_daily_YYYYMMDD_<source>_<utc|lst>.nc`, one file per day per source.
- **Recent days start as GEOS-IT and are replaced by MERRA-2** later, so a daily schedule re-processes the last 3 months and every row records its `source`.
- **LST (local solar time) files** are used so daily max/min follow India's local day. A UTC day would split Indian nights at 05:30 IST.
- Volume: ~6,170 days × ~12 MB ≈ **75 GB downloaded** once for the backfill. Free: GCP ingress, sponsored source bucket.

## 3. Variables kept

| Column | Source variable | Meaning | Units |
|---|---|---|---|
| `t2m` | T2M | temperature at 2 m, daily mean | °C |
| `t2m_max` / `t2m_min` | T2M_MAX / T2M_MIN | daily max / min | °C |
| `t2m_range` | T2M_RANGE | max − min | °C |
| `t2mdew` | T2MDEW | dew/frost point | °C |
| `t2mwet` | T2MWET | wet-bulb temperature (heat stress) | °C |
| `ts` | TS | earth skin temperature | °C |
| `prectotcorr` | PRECTOTCORR | bias-corrected total precipitation | mm/day |

Possible later addition: GPM **IMERG** precipitation (`s3://nasa-power/imerg/`, Zarr) for comparison with MERRA-2.

## 4. Architecture

```mermaid
flowchart LR
  S3[(s3://power-datastore<br/>NetCDF, us-west-2)] -->|anonymous| RW[Cloud Run job<br/>dagster-run-worker-power]
  GB[geoBoundaries IND ADM1] --> RW
  RW -->|days within 90 d| RAW[(GCS …-power-raw<br/>delete 90 d after Custom-Time)]
  RW -->|India cells| CUR[(GCS …-power-curated<br/>Parquet per month)]
  CUR -->|load job → met_daily$YYYYMM| BQ[(BigQuery nasa_power)]
  BQ --> T[region_daily → roll-up tables]
```

### 4.1 Dagster code location `power` (`app/power_pipeline/`)
It runs on its own Cloud Run job `dagster-run-worker-power` (2 vCPU / 4 GiB) as service account `dagster-run-power`.

| Asset | Partitions | What it does |
|---|---|---|
| `india_states` | — | geoBoundaries gbOpen IND ADM1 → BigQuery `states` (GEOGRAPHY + region). Fails with the list of any unmapped names. |
| `india_grid_cells` | — | Build the 3,250 bounding-box cells (lat 6–38°N, lon 67.5–98.125°E). BigQuery GIS keeps cells overlapping India, assigns each to the state with the **largest overlap**, and stores `india_m2` (cell ∩ India) as the weight. |
| `power_met_daily_india` | **monthly**, 2010-01 → current | For each day: MERRA-2 LST, else GEOS-IT LST. Download (8 threads), parse sequentially (HDF5 isn't thread-safe), keep India cells, then write one zstd Parquet per month. Days within 90 days are also copied raw with Custom-Time = data date. |
| `bq_met_daily` | monthly | Create `met_daily` if missing, then a **load job** into `met_daily$YYYYMM` with `WRITE_TRUNCATE`. Re-runs are idempotent. |
| check `met_daily_quality` | — | Whole table: T2M within −50…60 °C, max ≥ min, precipitation 0…1500 mm/day, null counts (WARN) |
| `bq_region_daily` | monthly | **Query job** with destination `region_daily$YYYYMM` (`WRITE_TRUNCATE`, date query parameters) computes area-weighted region × day values, plus `India` |
| `bq_region_monthly`, `bq_region_annual`, `bq_region_monsoon`, `bq_region_annual_anomaly`, `bq_cell_annual` | — | `CREATE OR REPLACE TABLE … AS SELECT` (§5.2). **`AutomationCondition.eager()`**: rebuilt automatically after upstream partitions change. |

**Jobs and automation:**
- `power_reference_job` → `power_monthly_job` (backfill: extract → `met_daily` → `region_daily`) → roll-ups. The roll-ups build themselves once all monthly partitions exist; `power_rollups_job` runs them manually.
- Sensor `power_rollups_automation` (running by default, every 5 min) evaluates the roll-ups' eager conditions. It's defined explicitly because Dagster's auto-created default sensor starts stopped.
- Schedule `power_daily_refresh` runs at 07:30 IST and re-processes the last 3 monthly partitions. It starts stopped.
- Backfill policy: up to 6 months per run, so 2010 → now is about 34 Cloud Run executions, at most 5 at once.
- **No S3 sensor:** the daemon VM has no internet route; Cloud Run run workers do.

### 4.2 Why area weights
A cell's area shrinks by about 20 % from 8°N to 37°N, and border and coastal cells are only partly in India. Region values are therefore `SUM(x × india_m2) / SUM(india_m2)` over non-null values. Each cell belongs to exactly one state and region, so nothing is double-counted.

### 4.3 Boundaries
- geoBoundaries gbOpen, `IND/ADM1`. Attribution required; the license is recorded in the asset metadata.
- Boundary datasets draw contested areas differently (e.g. Kashmir), which changes which cells count as India. To use another GeoJSON, change `GEOBOUNDARIES_API` / `india_states` and re-run the reference job.

## 5. BigQuery (`nasa_power`, us-central1)

### 5.1 Tables
| Table | Layout | Approx. size |
|---|---|---|
| `states` (`states_raw` staging) | — | ~36 rows |
| `grid_cells` (`grid_cells_raw` staging) | CLUSTER BY region, state | ~1,100 cells |
| `met_daily` | **PARTITION BY month(date)**, **CLUSTER BY region, state, cell_id** | ~1,100 × 6,170 ≈ 7M rows, < 1 GB |
| `region_daily` | PARTITION BY month(date), CLUSTER BY region | 6 regions × 6,170 days ≈ 37k rows |
| `region_monthly`, `region_annual`, `region_monsoon`, `region_annual_anomaly` | CLUSTER BY region | hundreds of rows each |
| `cell_annual` | CLUSTER BY region, state | ~1,100 × 17 years ≈ 19k rows |

**Why monthly partitions:**
- Each Dagster partition maps 1:1 onto a BigQuery partition, so a re-run replaces exactly one.
- It stays well under BigQuery's 10,000-partitions-per-table limit.
- `state` and `region` are copied onto every row for clustering. If the mapping changes, re-run the reference job and the backfill (minutes).

### 5.2 Aggregate tables (all persisted; no views)
| Table | Content |
|---|---|
| `region_daily` | area-weighted daily means per region **plus `region = 'India'`**; `includes_geosit` flag |
| `region_monthly` | mean T2M / max / min, hottest and coldest day, wet-bulb, **total precipitation**, `complete` flag |
| `region_annual` | calendar year: means, hottest day, annual rainfall, `complete` (≥ 365 days) |
| `region_monsoon` | June–September rainfall and temperature per region and year (`complete` = 122 days) |
| `region_annual_anomaly` | complete years minus the **2010–2020** regional baseline (°C and mm / %) |
| `cell_annual` | per cell and year with `cell_geog`, for maps (BigQuery Geo Viz / Looker Studio) |

### 5.3 BigQuery things to learn here (→ [[07 - BigQuery Learning Exercises (India Temperature & Rainfall)|note 07]])
- dataset location versus bucket location;
- load jobs with partition decorators versus an external table over the Parquet;
- partition pruning and clustering (compare *bytes processed*);
- GIS functions;
- query jobs writing to a partition decorator, and CTAS rebuilds (versus views or materialized views);
- dry runs and `maximum_bytes_billed`;
- `INFORMATION_SCHEMA.JOBS_BY_PROJECT`;
- a Looker Studio dashboard.

## 6. Infrastructure added (`terraform/power.tf` + small edits)
| Change | Detail |
|---|---|
| APIs | `bigquery`, `bigquerystorage` |
| Buckets | `…-power-curated` (no expiry; `dev/` deleted after 14 days), `…-power-raw` (delete 90 days after Custom-Time, safety net at 120 days by age) |
| BigQuery | `nasa_power`, `nasa_power_dev` (7-day table expiry) |
| Run worker | `dagster-run-worker-power`, 2 vCPU / 4 GiB, timeout 3600 s, retries 0 |
| Identity | `dagster-run-power`: Cloud SQL client (conditioned) and DB secret (via `runtime_service_accounts`); object admin + bucket reader on compute-logs, raw and curated buckets; `bigquery.jobUser` (project); `bigquery.dataEditor` on the two datasets. Daemon gets `actAs`. |
| Env (all components) | `DAGSTER_POWER_RAW_BUCKET`, `DAGSTER_POWER_CURATED_BUCKET`, `DAGSTER_POWER_BQ_DATASET` |
| Dagster config | `workspace.yaml` gains location `power`; `dagster.yaml` maps `power → dagster-run-worker-power` (checked by a Terraform `check` block) |
| Image | + xarray, netCDF4, boto3, pyarrow, pandas |

## 7. Cost estimate (approximate)
| Item | Estimate |
|---|---|
| Backfill (~34 runs × ~15–30 min × 2 vCPU / 4 GiB) | ~$2–5 one-off |
| Daily schedule (3 runs/day) | < $2 / month |
| GCS (curated ~0.5–1 GB, raw 90 days ~1.1 GB) | < $0.10 / month |
| BigQuery storage < 1 GB + light queries | expected within the free tier (verify) |
| Transfer AWS → GCP | $0 |

## 8. Region mapping (`app/power_pipeline/regions.py`)
| Region | States / UTs |
|---|---|
| **North** | Jammu & Kashmir, Ladakh, Himachal Pradesh, Punjab, Chandigarh, Haryana, Delhi, Uttarakhand, Uttar Pradesh, **Rajasthan** ⚑ |
| **West** | Gujarat, Maharashtra, Goa, Dadra & Nagar Haveli and Daman & Diu |
| **Central** | Madhya Pradesh, Chhattisgarh |
| **East** | Bihar, Jharkhand, Odisha, West Bengal, Sikkim, Assam, Arunachal Pradesh, Nagaland, Manipur, Mizoram, Tripura, Meghalaya, **Andaman & Nicobar Islands** ⚑ |
| **South** | Andhra Pradesh, Telangana, Karnataka, Tamil Nadu, Kerala, Puducherry, Lakshadweep |

⚑ Judgement calls (defaults; edit `REGION_BY_STATE`). Old and variant names (Orissa, Uttaranchal, "NCT of Delhi", "&" vs "and", pre-2020 Dadra/Daman split) are resolved by `ALIASES`.

## 9. Verification
- `tests/test_power.py` passes offline:
  - a synthetic NetCDF on the real 361 × 576 grid, including a missing variable;
  - source choice (MERRA-2 > GEOS-IT, LST only);
  - region aliases;
  - all BigQuery SQL parses as BigQuery dialect;
  - single- and multi-partition runs with fake S3/GCS/BigQuery: Parquet rows, raw copies, load decorator `met_daily$202501`, asset check;
  - `region_daily$202501` query destination with date parameters, and the five roll-up tables built in dependency order with eager conditions;
  - schedule partition keys.
- `dagster definitions validate` passes for both code locations; `dagster.yaml` passes the launcher's config schema.
- `terraform validate` passes (google 8.12).
- **Local smoke test** (Docker, `scripts/dev_power_docker.sh`) against real S3, geoBoundaries and BigQuery (`nasa_power_dev`): all assets succeeded after one fix, the `region_monthly` GROUP BY error (`month` now computed in a CTE).
- **Deployed 2026-12-07** on Option A:
  - image built and pushed; `terraform apply` added the power resources;
  - `power_reference_job` built `states` and `grid_cells`;
  - the backfill of every monthly partition from 2010-01 succeeded on `dagster-run-worker-power`;
  - `power_rollups_job` built all five roll-up tables in `nasa_power`.
- **Sensor:** `power_rollups_automation` (eager, every ~5 min) is running.
  - One tick failed at 12:38 IST with `DagsterUserCodeUnreachableError`: the daemon-spawned code server was briefly unreachable while the backfill loaded the `e2-small` daemon VM. Tick durations dropped from ~1.5–2 min during the backfill to ~2 s afterwards, which fits that explanation.
  - There were no OOM kills (container ~900 MB of 1.9 GB). It recovered on its own, so the VM stays `e2-small`.
  - If it recurs during large backfills: set `daemon_machine_type = "e2-medium"` (an in-place update), or run long-lived code servers.
- **Not yet enabled:** the `power_daily_refresh` schedule (07:30 IST, last 3 partitions). It is STOPPED by default; turn it on in Automation.

Data: NASA POWER (CC BY 4.0) via the Registry of Open Data on AWS. Boundaries: geoBoundaries.
