# NASA POWER → India pipeline: how it works end to end

How the Dagster code location `power` (`app/power_pipeline/`) turns NASA POWER's global daily NetCDF files into India temperature and rainfall tables in BigQuery.

**Related docs:** design decisions are in [[06 - NASA POWER India Pipeline Design|note 06]], deploy steps in [[dagster-option-a/README|README]], and BigQuery exercises and the Data Studio dashboard in notes 07 and 08.

> Written 2026-12-18 from the code as deployed; updated the same day for `bq_map_geo` (web-app map shapes) and the schedule now running by default, and on 2026-12-30 for the state tables (`cell_state_weights`, `state_daily`, `state_monthly`). If the code changes, the code wins: update this file.

---

## 1. The whole flow on one page

```mermaid
flowchart LR
  subgraph ext[External sources]
    GB[geoBoundaries API<br/>IND ADM1 GeoJSON]
    S3[(s3://power-datastore<br/>v10/daily NetCDF<br/>public, us-west-2)]
  end

  subgraph ref[power_reference — run once]
    IS[india_states]
    IG[india_grid_cells]
    CW[bq_cell_state_weights<br/>+ check cell_state_weights_quality]
  end

  subgraph met[power_met — monthly partitions]
    PM[power_met_daily_india]
  end

  subgraph bq[power_bigquery]
    BM[bq_met_daily<br/>+ check met_daily_quality]
    BR[bq_region_daily]
    SD[bq_state_daily]
    SM[bq_state_monthly]
    RM[bq_region_monthly]
    RA[bq_region_annual]
    RS[bq_region_monsoon]
    RX[bq_region_annual_anomaly]
    CA[bq_cell_annual]
    MG[bq_map_geo<br/>+ check map_geo_quality]
  end

  GB --> IS --> IG
  IG --> PM
  S3 --> PM
  PM -->|Parquet in GCS| BM
  BM --> BR
  IG --> BR
  BR --> RM & RA & RS
  RA --> RX
  BM --> CA
  IG --> CA
  IS --> MG
  IG --> CW
  BM --> SD
  CW --> SD
  SD --> SM

  PM -.->|last 90 days only| RAW[(GCS raw bucket<br/>global NetCDF copies)]
```

| Stage | Assets | Writes | Runs |
|---|---|---|---|
| **1. Reference** | `india_states`, `india_grid_cells`, `bq_cell_state_weights` (+ check) | BigQuery `states_raw` → `states`, `grid_cells_raw` → `grid_cells`, `cell_state_weights` | Once (`power_reference_job`), or again if boundaries or region mapping change |
| **2. Extract** | `power_met_daily_india` | One Parquet file per month in the curated bucket; raw NetCDF copies of recent days in the raw bucket | Per month (`power_monthly_job`) |
| **3. Load** | `bq_met_daily` (+ check `met_daily_quality`) | BigQuery `met_daily`, one partition per month | Same run as stage 2 |
| **4. Regional and state daily** | `bq_region_daily`, `bq_state_daily` | BigQuery `region_daily` and `state_daily`, one partition per month each | Same run as stage 2 |
| **5. Roll-ups** | `bq_region_monthly`, `bq_region_annual`, `bq_region_monsoon`, `bq_region_annual_anomaly`, `bq_cell_annual`, `bq_state_monthly`, plus `bq_map_geo` (+ check `map_geo_quality`) | Six small weather tables plus the web app's map shapes, fully rebuilt | Automatically after stage 4 (`power_rollups_automation`), or manually (`power_rollups_job`) |

---

## 2. Where it runs

```mermaid
sequenceDiagram
  participant UI as Webserver (Cloud Run service, IAP)
  participant D as Daemon (Compute Engine VM)
  participant PG as Cloud SQL Postgres
  participant CR as Cloud Run job dagster-run-worker-power
  participant EXT as S3 / GCS / BigQuery

  UI->>PG: launch run (enqueued)
  Note over D: schedule / sensor / backfill daemons also enqueue runs
  D->>PG: QueuedRunCoordinator dequeues (max 5 concurrent)
  D->>CR: CloudRunRunLauncher: run.jobs.runWithOverrides
  CR->>CR: entrypoint: Cloud SQL Auth Proxy + DB password from Secret Manager
  CR->>EXT: execute the run's assets
  CR->>PG: events, materializations, metadata
  CR->>EXT: compute logs → GCS
  D->>CR: run monitoring polls status every 60 s
```

- **Code location:** `power`, loaded from the module `power_pipeline.definitions` (`app/workspace.yaml`). The same image also serves the webserver, the daemon and the run workers.
- **Run launcher:** in `dagster.yaml`, `job_name_by_code_location` maps `power` → Cloud Run job **`dagster-run-worker-power`**:
  - 2 vCPU / 4 GiB;
  - service account `dagster-run-power`;
  - 3600 s timeout.

  A Terraform `check` block fails `plan` if the YAML and the Terraform job name drift apart.
- **Concurrency guardrail:** `QueuedRunCoordinator`, `max_concurrent_runs: 5`.
- **Run monitoring:** the daemon fails a run whose Cloud Run execution died. It allows a 300 s start timeout for image pull plus proxy plus code load.
- **Retries:** `max_retries: 0` by default. Opt in per job with the `dagster/max_retries` tag.

### 2.1 Configuration (resources)
Every value comes from environment variables that Terraform sets on all components (`terraform/locals.tf`, `common_env`).

| Resource | Class | Purpose | Key settings |
|---|---|---|---|
| `power` | `PowerConfig` (`resources.py`) | Where to write | `project` ← `GOOGLE_CLOUD_PROJECT`; `dataset` ← `DAGSTER_POWER_BQ_DATASET` (`nasa_power`); `raw_bucket` ← `DAGSTER_POWER_RAW_BUCKET`; `curated_bucket` ← `DAGSTER_POWER_CURATED_BUCKET`; `prefix` ← `DAGSTER_POWER_PREFIX` (`""` in the cloud, `dev/` locally); `raw_retention_days` = 90; `download_workers` = 8 |
| `power_source` | `PowerSource` | **Unsigned** (anonymous) boto3 S3 client for the public bucket | region `us-west-2`, adaptive retries ×8, 16 pooled connections |
| `gcs` | `dagster_gcp.GCSResource` | GCS client | project |
| `bigquery` | `dagster_gcp.BigQueryResource` | BigQuery client | project, location ← `GOOGLE_CLOUD_REGION` (`us-central1`) |

Helpers on `PowerConfig`:
- `ds()` → `` `project.dataset` `` for SQL;
- `table(name)` → `project.dataset.name` for the client API;
- `curated_blob(month)` → `{prefix}met_daily/year=YYYY/month=MM/part-000.parquet`.

### 2.2 Partitions and backfills
- `power_partitions = MonthlyPartitionsDefinition(start_date="2010-01-01", end_offset=1)`. There is one partition per calendar month, and `end_offset=1` includes the **current, still-filling month**.
- `power_backfill = BackfillPolicy.multi_run(max_partitions_per_run=6)`: a backfill packs up to 6 months into one run. 2010-01 → 2026-12 is 204 months, which is **34 Cloud Run executions**, at most 5 at a time.
- Inside a run, each partitioned asset loops over `context.partition_keys`, so one run handles its 6 months sequentially.

---

## 3. Stage 1: reference data (`power_reference` group)

### 3.1 `india_states` → `states_raw` → `states`
1. **Discover the file:**
   - `GET https://www.geoboundaries.org/api/current/gbOpen/IND/ADM1/` returns metadata about the dataset, not shapes.
   - It uses `simplifiedGeometryGeoJSON` if offered, else `gjDownloadURL` (full resolution).
2. **Download** the GeoJSON (300 s timeout).
3. **One row per state/UT**, built in Python:

   | Column | Source |
   |---|---|
   | `state` | `properties.shapeName` (fallback `name`) |
   | `state_key` | `regions.normalize(name)`: accents stripped, lower-case, `&`→`and`, punctuation removed, a leading "the" and a trailing "state"/"union territory"/"ut" dropped, then old or variant names mapped through `ALIASES` (e.g. Orissa → odisha) |
   | `state_iso` | `properties.shapeISO` |
   | `region` | `regions.region_for(name)` = `REGION_BY_STATE[normalize(name)]` |
   | `geojson` | the feature's `geometry`, serialised to a **JSON string** |

4. **Fail loudly on unmapped names.** If any boundary name has no region, the asset raises `dg.Failure` listing them, so a renamed state can't silently disappear. Fix it by adding the name to `REGION_BY_STATE` or `ALIASES`.
5. **Load** with `client.load_table_from_json(rows, "nasa_power.states_raw")`, using `WRITE_TRUNCATE` and an explicit schema of 5 `STRING` columns. It's a load job, so it isn't billed as query processing.
6. **Convert to geography in SQL** (`sql.states_ctas`):
   ```sql
   CREATE OR REPLACE TABLE nasa_power.states AS
   SELECT state, state_key, state_iso, region,
          ST_GEOGFROMGEOJSON(geojson, make_valid => TRUE) AS geog
   FROM nasa_power.states_raw
   ```
   `make_valid => TRUE` repairs minor defects, such as edges that cross each other, instead of failing.
7. **Metadata:** state count, count per region, and boundary source, licence, year and URL. geoBoundaries requires attribution.

**Why a raw table plus a CTAS:** BigQuery parses and repairs the geography, not Python, and the raw strings stay available for debugging.

### 3.2 `india_grid_cells` → `grid_cells_raw` → `grid_cells`
Depends on `india_states`.
1. **Generate the candidate cells** (`source.grid_cells_in_bbox`):
   - every MERRA-2/GEOS-IT cell centre in the India bounding box: lat 6.0–38.0 in 0.5° steps, lon 67.5–98.125 in 0.625° steps;
   - that is 65 × 50 = **3,250 cells**;
   - each gets a WKT rectangle and a global `cell_id = lat_idx × 576 + lon_idx`.
2. **Load** into `grid_cells_raw` (`WRITE_TRUNCATE`; `cell_id`, `lat`, `lon`, `wkt`).
3. **Intersect with the states** (`sql.grid_cells_ctas`):
   - `ST_GEOGFROMTEXT(wkt, planar => TRUE)` keeps cell edges straight in lon/lat. Geodesic edges would bow between corners.
   - It joins cells to states with `ST_INTERSECTS`, and computes `overlap_m2 = ST_AREA(ST_INTERSECTION(cell, state))`.
   - **Each cell is assigned to the state it overlaps most** (`QUALIFY ROW_NUMBER() … = 1`), and that state's region.
   - `india_m2` = the cell's total overlap with India; this is the **area weight** used for every regional average. `india_fraction` = `india_m2 / cell_m2`.
   - Cells with no overlap (sea, neighbouring countries) are dropped. Roughly 1,100 cells remain.
   - The table is clustered by `region, state`.
4. **Metadata:** cells in the bounding box, India cells, India area in km² (a sanity check: about 3.3 million km², depending on the boundary file), and a per-region table.

### 3.3 `bq_cell_state_weights` → `cell_state_weights` (added 2026-12-30)
Depends on `india_grid_cells`, which writes `grid_cells_raw`, and on `states`.
- **Same intersection as `grid_cells`, but every cell–state overlap is kept.** `grid_cells` gives each cell to the one state it overlaps most, which is right for regions. But small states and UTs (Delhi, Chandigarh, Goa, Puducherry, Lakshadweep, …) would get few or no cells.
- **Columns:** `cell_id, state, area_key` (the web app's id: `state_key` with spaces as hyphens), `region, overlap_m2`. `overlap_m2` is the weight for state means. Clustered by `area_key`.
- **Check `cell_state_weights_quality`** (severity **ERROR**): every state/UT overlaps at least one cell. Its metadata lists the states with the fewest cells; those are the "coarse estimate" cases in the app.
- Part of `power_reference_job`. Re-run it when boundaries change.

---

## 4. Stage 2: extract (`power_met` group)

### 4.1 `power_met_daily_india` (partitioned by month)
Depends on `india_grid_cells`. For each month in the run:

1. **Load the India cell list** from BigQuery (`cell_id, state, region` from `grid_cells`). If it's empty, the asset fails with "materialize india_states and india_grid_cells first".
2. **Which days:** `month_days(month, today)` gives every day of the month **up to today (UTC)**.
3. **What's published:**
   - `list_month(s3, month)` pages through `s3://power-datastore/v10/daily/YYYY/MM/`;
   - it keeps names matching `power_10_daily_YYYYMMDD_<source>_<lst|utc>.nc`, and **only `lst` files**.

   Local solar time keeps India's day intact: a UTC day would split Indian nights at 05:30 IST.
4. **Pick one source per day** (`choose_files`): **`merra2` first, else `geosit`**.
   - MERRA-2 is the reanalysis of record but runs about a month behind.
   - GEOS-IT (available from 2024-01-15) fills in the most recent days.
   - Days with neither are reported as `missing_days`.
5. **Nothing published?**
   - If the month ended more than 7 days ago, the asset **fails**: something is wrong upstream.
   - Otherwise it records "nothing published yet" and moves on. This is normal for the first days of a new month.
6. **Download in parallel:**
   - 8 worker threads download files to a temporary directory (about 12 MB each).
   - **Raw copy:** for days within the last 90 days, the global file is also uploaded to the raw bucket under the same key, with GCS **Custom-Time = that day**. A bucket lifecycle rule deletes it 90 days after Custom-Time, with a safety net 120 days after upload.
7. **Parse one file at a time**, on the main thread, because NetCDF/HDF5 isn't thread-safe (`source.extract_india`):
   - sort by lat/lon and keep the 8 variables that are present: `T2M, T2M_MAX, T2M_MIN, T2M_RANGE, T2MDEW, T2MWET, TS, PRECTOTCORR`;
   - slice to the India bounding box and convert to rows;
   - add any variable missing from the file as a NULL column, so the schema never changes;
   - rename to lower case, compute `cell_id`, and **inner join with the India cells** (dropping sea and neighbour cells, and adding `state` and `region`);
   - add `date` and `source`, and cast values to `float32`.
8. **Write one Parquet file per month:**
   - concatenate the days, sort by `date, cell_id`, and write **zstd Parquet** to `gs://<curated>/{prefix}met_daily/year=YYYY/month=MM/part-000.parquet`, overwriting any previous version.
   - Columns: `date, cell_id, lat, lon, state, region, source, t2m, t2m_max, t2m_min, t2m_range, t2mdew, t2mwet, ts, prectotcorr`.
9. **Metadata per month:** days, missing days, file count per source, rows, Parquet MB, and the GCS URI.

Rough volume: about 1,100 cells × about 30 days ≈ 33,000 rows per month.

---

## 5. Stages 3–4: BigQuery (`power_bigquery` group)

### 5.1 `bq_met_daily` (partitioned by month)
Depends on `power_met_daily_india`.
1. **Create the table if needed:** `met_daily`, with:
   - `PARTITION BY` **month** on `date`;
   - `CLUSTER BY region, state, cell_id`;
   - an explicit schema with column descriptions (the Parquet `float32` values land as `FLOAT64`).
2. **For each month:** if the Parquet file is missing, skip it with a note. Otherwise:
   ```python
   client.load_table_from_uri(
       "gs://<curated>/met_daily/year=YYYY/month=MM/part-000.parquet",
       "project.nasa_power.met_daily$YYYYMM",   # partition decorator
       LoadJobConfig(source_format=PARQUET, write_disposition=WRITE_TRUNCATE, schema=MET_SCHEMA))
   ```
   The `$YYYYMM` decorator plus `WRITE_TRUNCATE` means **this month's partition is replaced and nothing else is touched**, so re-runs are idempotent. It's a load job, so it's free.
3. **Metadata:** rows loaded and job id per month.

**Asset check `met_daily_quality`** (severity **WARN**): runs after `bq_met_daily` over the **whole table** and counts:
- `t2m` outside −50…60 °C;
- `t2m_max < t2m_min`;
- `prectotcorr` below 0 or above 1500 mm/day;
- NULL `t2m` and NULL `prectotcorr`;

along with row count, distinct days and min/max date. It fails (as a warning) if any of the first three counts is above 0.

### 5.2 `bq_region_daily` (partitioned by month)
Depends on `bq_met_daily` and `india_grid_cells`.
1. `CREATE TABLE IF NOT EXISTS region_daily`, partitioned by month on `date` and clustered by `region`.
2. **For each month**, a parameterised query job (`@month_start`, `@month_end`) with **destination `region_daily$YYYYMM`** and `WRITE_TRUNCATE`:
   - joins `met_daily` to `grid_cells` for the weight `w = india_m2`;
   - duplicates every row as **`region = 'India'`** (a `UNION ALL` with `REPLACE`), so the national figure comes from the same query;
   - computes the **area-weighted mean** of each variable: `SUM(x·w) / SUM(w over non-NULL x)`. A cell missing one variable doesn't drag that variable's average down.
   - Output per date and region: `t2m_c, t2m_max_c, t2m_min_c, t2m_range_c, t2mdew_c, t2mwet_c, ts_c, precip_mm_day, cells, includes_geosit`.
3. **Metadata:** rows, bytes processed and job id per month.

**Why area weights:** border cells are only partly in India, and cell areas shrink with latitude. Weighting by the in-India area makes "India's average temperature" mean exactly that.

### 5.3 `bq_state_daily` (partitioned by month, added 2026-12-30)
Depends on `bq_met_daily` and `bq_cell_state_weights`.
- `CREATE TABLE IF NOT EXISTS state_daily`, partitioned by month on `date` and clustered by `region, area_key`.
- For each month, a parameterised query job (`@month_start`, `@month_end`) writes to **`state_daily$YYYYMM`** with `WRITE_TRUNCATE`. It's the same area-weighted mean as `region_daily`, but per state, weighted by `overlap_m2`, and `cells` counts the cells the value rests on.
- In `power_monthly_job`, so the daily schedule keeps states current with regions. A first build needs **one backfill of `bq_state_daily` alone**: BigQuery query jobs only, no S3 downloads.

---

## 6. Stage 5: roll-ups (unpartitioned, automated)

All seven are built by one factory, `_rollup_asset()`. Each runs a `CREATE OR REPLACE TABLE … AS SELECT` from `sql.py`, then counts rows. All are **tables, not views**, clustered by region (and state for `cell_annual`).

| Asset → table | Depends on | Grain | Content |
|---|---|---|---|
| `bq_region_monthly` → `region_monthly` | `bq_region_daily` | month × region | mean, max and min temperature, hottest and coldest day, wet-bulb, **total rainfall**, `days`, `days_in_month`, `complete`, `includes_geosit` |
| `bq_region_annual` → `region_annual` | `bq_region_daily` | year × region | means, hottest day, **annual rainfall**, `complete` (≥ 365 days) |
| `bq_region_monsoon` → `region_monsoon` | `bq_region_daily` | year × region | **JJAS** (June–September) rainfall `jjas_precip_mm` and temperature `jjas_t2m_c`; `complete` = 122 days |
| `bq_region_annual_anomaly` → `region_annual_anomaly` | `bq_region_annual` | complete year × region | difference from the **2010–2020** regional baseline: °C for temperatures, mm and % for rainfall |
| `bq_cell_annual` → `cell_annual` | `bq_met_daily`, `india_grid_cells` | year × cell | per-cell yearly means and rainfall, with `cell_geog` for maps |
| `bq_state_monthly` → `state_monthly` | `bq_state_daily` | month × state/UT | the same columns as `region_monthly`, keyed by `area_key` (+ `state`, `region`), plus `cells` |
| `bq_map_geo` → `map_geo` | `india_states` | one row per shape | the shapes the web app draws (note 09): `level` (`india` / `region` / `state`), `area_key` (URL id: `india`, lower-case region, or `state_key` with spaces as hyphens), `name`, `region`, simplified, **polygon-only** `geog` (each part simplified on its own, about 2 km tolerance for India and regions and 1 km for states; parts under 100 km², such as Lakshadweep's islands, are kept unsimplified so they don't collapse into lines or points), `area_km2`, `bbox` for zooming |

**Asset check `map_geo_quality`** (severity **ERROR**): exactly 1 India row and 5 region rows, at least one state, no duplicate `level:area_key`, no empty shapes, and **only Polygon/MultiPolygon** shapes. Lines or points draw as long wedges on the web map, as seen on 2026-12-18. The web app relies on all of these.

### 6.1 How they get rebuilt (declarative automation)
- Each roll-up has **`AutomationCondition.eager()`**: request a rebuild when **any upstream partition is updated** (for `map_geo`: when `india_states` is re-materialized), provided nothing upstream is missing or still running.
- These conditions are evaluated by the sensor **`power_rollups_automation`**:
  - an `AutomationConditionSensorDefinition`, scoped to the seven roll-ups;
  - **RUNNING by default**;
  - evaluated at most every 300 s.

  It's defined explicitly because Dagster's auto-created default automation sensor starts STOPPED.
- **Dependency order is respected:** `region_annual_anomaly` waits for `region_annual`.
- Within one evaluation, the sensor requests every roll-up whose upstream changed, so a monthly run leads to a single batch of rebuilds a few minutes later.

---

## 7. Jobs, schedule and sensor: how runs start

| Definition | Kind | Selects | When |
|---|---|---|---|
| `power_reference_job` | job | `india_states`, `india_grid_cells`, `bq_cell_state_weights` | Manually: first build, or after a boundary or region mapping change |
| `power_monthly_job` | partitioned job | `power_met_daily_india` → `bq_met_daily` → `bq_region_daily` + `bq_state_daily` | Backfill (first build), the schedule, or manual partitions |
| `power_rollups_job` | job | the 7 roll-ups | First build or a manual rebuild; normally the sensor does this |
| `power_daily_refresh` | schedule on `power_monthly_job` | the **last 3 monthly partitions** | `30 7 * * *` **Asia/Kolkata** (07:30 IST). **RUNNING by default** since 2026-12-18; stopping it in the UI overrides the code default |
| `power_rollups_automation` | automation sensor | the 7 roll-ups | Every ~5 min, **RUNNING by default** |

**Why the last 3 months every day:** GEOS-IT adds new days daily, and MERRA-2 replaces GEOS-IT days about a month later. Re-processing the current and previous two months picks up both. Each re-run is idempotent: the partition is overwritten. The schedule's `run_key = "{partition}@{YYYYMMDD}"` prevents a duplicate run of the same partition on the same day.

### 7.1 First build
1. Run `power_reference_job` (a couple of minutes).
2. Backfill `power_monthly_job` for every partition, 2010-01 → the current month (34 runs of up to 6 months each, at most 5 in parallel).
3. Run `power_rollups_job` once, or let `power_rollups_automation` do it after the backfill.
4. `power_daily_refresh` is already running (code default).

**Adding the state tables to an existing deployment (2026-12-30).** You don't need to re-run the S3 backfill:
1. Materialize `bq_cell_state_weights`, and check that `cell_state_weights_quality` passes.
2. Materialize **one** partition of `bq_state_daily` as a test, then backfill `bq_state_daily` alone over all partitions (BigQuery queries only).
3. `bq_state_monthly` then builds itself through `power_rollups_automation`.

### 7.2 Steady state, every day
```
07:30 IST  schedule → 3 runs: power_monthly_job [M-2], [M-1], [M]
             each: S3 → Parquet (GCS) → met_daily$YYYYMM → region_daily$YYYYMM + state_daily$YYYYMM
+~5 min    power_rollups_automation sees updated upstream partitions
             → 1 run rebuilding region_monthly, region_annual, region_monsoon, cell_annual, state_monthly
             → then region_annual_anomaly
```

---

## 8. Where the data lives

| Location | Content | Retention |
|---|---|---|
| `gs://dagster-explore-dev-dagster-power-curated/met_daily/year=YYYY/month=MM/part-000.parquet` | India-only daily rows, one file per month (zstd Parquet) | Kept. `dev/…` from local runs is deleted after 14 days |
| `gs://dagster-explore-dev-dagster-power-raw/v10/daily/YYYY/MM/power_10_daily_*_lst.nc` | Global NetCDF copies of recent days | 90 days after Custom-Time (safety net: 120 days after upload). Older originals stay on AWS for free |
| BigQuery `nasa_power.states_raw`, `grid_cells_raw` | Staging for reference data | Overwritten on each reference run |
| BigQuery `nasa_power.states`, `grid_cells` | Reference geography, region mapping, area weights | Kept |
| BigQuery `nasa_power.met_daily` | Cell × day, partitioned by month, clustered by region/state/cell | Kept |
| BigQuery `nasa_power.region_daily` | Region × day (plus India), partitioned by month | Kept |
| BigQuery `nasa_power.cell_state_weights` | Every cell × state overlap (weights) | Overwritten on each reference run |
| BigQuery `nasa_power.state_daily` | State/UT × day, partitioned by month | Kept |
| BigQuery `nasa_power.state_monthly` | State/UT × month | Rebuilt on change |
| BigQuery `nasa_power.region_monthly`, `region_annual`, `region_monsoon`, `region_annual_anomaly`, `cell_annual` | Roll-ups | Rebuilt on change |
| BigQuery `nasa_power.map_geo` | Map shapes for the web app | Rebuilt when `states` changes |
| BigQuery `nasa_power_dev` | Same tables from local runs (`DAGSTER_POWER_BQ_DATASET=nasa_power_dev`) | Tables expire after 7 days |

---

## 9. Re-running and idempotency

| Re-run | Effect |
|---|---|
| A monthly partition | Parquet overwritten → `met_daily$YYYYMM` replaced → `region_daily$YYYYMM` replaced → roll-ups rebuilt by the sensor. No duplicates. |
| `power_reference_job` | `states` and `grid_cells` rebuilt, then `map_geo` by the sensor. **If the region mapping or boundaries changed**, also re-run the full `power_monthly_job` backfill: `state` and `region` are copied onto every `met_daily` row and Parquet file. |
| A roll-up | `CREATE OR REPLACE` gives the same result for the same inputs. |
| A partition with no data yet | Extract records "nothing published yet"; load skips "no Parquet for this month yet". Neither fails. |

---

## 10. Failure modes seen so far

| Symptom | Cause | Fix |
|---|---|---|
| `boundary names have no region: [...]` | geoBoundaries renamed or added a state or UT | Add it to `REGION_BY_STATE` or `ALIASES` in `regions.py`, rebuild the image, re-run `power_reference_job` |
| `grid_cells is empty` | Monthly job ran before the reference job | Run `power_reference_job` first |
| `No lst files for YYYY-MM` | A month that ended more than 7 days ago has nothing on S3 | Check the S3 prefix or naming; the dataset version may have changed |
| `region_monthly` 400 "column date … neither grouped nor aggregated" | Fixed 2026-12: `month` is computed in a CTE before grouping | — |
| `power_rollups_automation` tick: `DagsterUserCodeUnreachableError` | The daemon's code server was briefly unreachable while the VM was busy (seen once during the backfill) | Transient; next tick succeeds. If it recurs: `daemon_machine_type = "e2-medium"` |
| `met_daily_quality` WARN | Out-of-range values, max < min, or NULLs | Inspect the metadata counts; find the dates with a query on `met_daily` |
| `cell_state_weights_quality` ERROR | A state/UT overlaps no grid cell (only possible for a speck smaller than the overlap precision, or a broken boundary) | Check the state's shape in `states`; fix the boundary source and re-run `power_reference_job` |
| `map_geo_quality` ERROR | Wrong number of India/region rows, duplicate keys (two states normalising to the same `state_key`) or an empty shape | Check `states` for the offending names; fix `regions.normalize` / `ALIASES`, re-run `power_reference_job` |

---

## 11. Code map

| File | Role |
|---|---|
| `power_pipeline/definitions.py` | `Definitions`: assets, the check, 3 jobs, schedule, automation sensor, resources from env vars |
| `power_pipeline/assets.py` | All assets, the asset check, partitions and backfill policy, the roll-up factory |
| `power_pipeline/sql.py` | All BigQuery SQL: CTAS for states and grid cells, `region_daily` DDL and select, 5 weather roll-ups plus `map_geo`, quality queries |
| `power_pipeline/source.py` | Pure functions, no Dagster: list S3, choose a source per day, extract India from NetCDF, generate grid cells |
| `power_pipeline/constants.py` | Bucket and prefix, source priority, LST, grid geometry, bounding box, variables, geoBoundaries URL, start date |
| `power_pipeline/regions.py` | State/UT → region mapping, name normalisation and aliases |
| `power_pipeline/resources.py` | `PowerConfig` (destinations) and `PowerSource` (unsigned S3 client) |
| `app/workspace.yaml` | Registers the `power` code location |
| `app/dagster_home/dagster.yaml` | Instance: Postgres, queued coordinator, Cloud Run launcher mapping, run monitoring, GCS compute logs |
| `terraform/power.tf` | Buckets and lifecycle, datasets, run-worker Cloud Run job, `dagster-run-power` service account and IAM |
| `terraform/viz.tf` | The web app's service account (BigQuery job user + `nasa_power` reader) and, once `viz_image` is set, its Cloud Run service behind IAP |
| `tests/test_power.py` | Offline tests with synthetic NetCDF and fake S3/GCS/BigQuery |

Data: NASA POWER (CC BY 4.0) via the Registry of Open Data on AWS. Boundaries: geoBoundaries gbOpen (attribution required).
