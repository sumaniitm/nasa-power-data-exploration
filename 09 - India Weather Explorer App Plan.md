---
tags: [gcp, cloud-run, bigquery, fastapi, maplibre, nasa-power, app, plan]
created: 2026-12-18
updated: 2026-12-18
status: phase 1 deployed 2026-12-22; phase 2a deployed; phase 2b code done 2026-12-30 (pipeline backfill + app deploy pending)
---

# India Weather Explorer: build plan

Back to [[00 - Dagster on GCP (Index)]] · Data comes from [[dagster-option-a/PIPELINE_DETAILS|PIPELINE_DETAILS]] (BigQuery `nasa_power`)

**Goal:** a web app that shows India's temperature and rainfall on a map by region, then lets the user narrow down to a region or a state, a year, a month and finally a week. It is built **one phase at a time**: phase 1 (features 1 and 2) is deployed and working before anything else is added. **No login screen** in the app; access is restricted at the edge by IAP (§8).

| # | Feature | Phase |
|---|---|---|
| 1 | Map of India | **1** |
| 2 | Regions coloured by the chosen metric (temperature or precipitation) for the **current year and month** | **1** |
| 3 | Choose a **region or a state** (drill down India → region → state) | 2a (region), 2b (state) |
| 4 | Choose a year (default: current year) | 3 |
| 5 | Choose a month (default: current month) | 4 |
| 6 | Choose a week (ISO, Monday–Sunday) and see how the metric varied day by day | 5 |

---

## 1. Architecture

```mermaid
flowchart LR
  U[Browser<br/>MapLibre GL JS + Chart.js] -->|HTTPS, IAP sign-in| CR
  subgraph CR[Cloud Run service power-viz, scale to zero]
    FE[Static frontend<br/>HTML / CSS / JS modules]
    API[FastAPI JSON API<br/>/api/...]
  end
  API -->|parameterised queries<br/>max bytes billed, cached| BQ[(BigQuery nasa_power<br/>map_geo · region_monthly / daily<br/>state_monthly / daily)]
  D[Dagster power pipeline<br/>daily 07:30 IST] -->|refreshes| BQ
  AR[Artifact Registry<br/>power-viz image] --> CR
```

- **Backend: FastAPI** (Python), served by uvicorn.
  - A small JSON API over BigQuery.
  - FastAPI generates the **OpenAPI docs at `/docs`** automatically, which is handy for exploring and testing each endpoint as it is added.
  - It also serves the frontend's static files, so the whole app is **one Cloud Run service on one origin**: no CORS, and IAP protects both.
- **Frontend:** plain HTML, CSS and **JavaScript ES modules**, with **no build step** for now.
  - **[MapLibre GL JS](https://maplibre.org/)** for the map. Its style is **self-contained**: a plain background plus our own region polygons, with no third-party basemap tiles, API keys or tile-usage terms to manage. A tiled basemap can be added later if wanted.
  - **[Chart.js](https://www.chartjs.org/)** for the week chart (phase 5), with filled min–max bands.
  - Library files are **pinned and vendored** into `static/vendor/`, so there's no CDN dependency at runtime.
  - If the UI grows, TypeScript plus Vite can be added later without changing the API.
- **Hosting:** a new **Cloud Run service `power-viz`** in `dagster-explore-dev`, `us-central1`:
  - min instances 0, max 2;
  - 1 vCPU / 512 MiB;
  - its own service account with `bigquery.jobUser` (project) and `bigquery.dataViewer` (dataset `nasa_power` only);
  - **IAP enabled** on the service (direct Cloud Run IAP, as for the Dagster webserver; it reuses the OAuth client already set up for this project).
- **Data:** read-only BigQuery queries against small Dagster-built tables. The app never touches `met_daily` (the big table) or GCS.
- **Infra as code:** a new `terraform/viz.tf` beside the existing Option A Terraform. The image goes to the same Artifact Registry repo, as `power-viz`.

### 1.1 Code layout
```
dagster-option-a/
  viz/
    Dockerfile
    requirements.txt          # fastapi, uvicorn, google-cloud-bigquery, cachetools (pinned)
    api/
      main.py                 # FastAPI app: mounts /api routers + static files
      routes.py               # endpoints (grow per phase)
      data.py                 # data layer: the only module that talks to BigQuery
      periods.py              # "current" year/month in IST, availability, ISO week lists
      models.py               # Pydantic response models (also document the API)
    static/
      index.html
      app.js                  # state + wiring (grows per phase)
      map.js                  # MapLibre setup, region layers, colouring, click/hover
      chart.js                # week chart (phase 5)
      styles.css
      vendor/                 # pinned maplibre-gl, chart.js
    tests/
      test_periods.py  test_data.py  test_api.py
  scripts/dev_viz_docker.sh   # local run in Docker (Intel Mac), ADC mounted, :8080
  terraform/viz.tf
```

---

## 2. Data the app needs

| Need | Table | Exists? | Used from |
|---|---|---|---|
| Shapes for the map | **`map_geo`**: one row per shape, with `level` ∈ {india, region, state}: the India outline, the 5 regions dissolved from `states`, and each state/UT, simplified, with a GeoJSON string | **New** Dagster asset (phase 0) | Phase 1 (India and regions), 2b (states) |
| Region value for a month | `region_monthly`: **`t2m_max_c`** (mean daily maximum), `precip_mm`, `days`, `days_in_month`, `complete`, `includes_geosit` | ✅ | Phases 1–4 |
| Baseline for "vs normal" | `region_monthly` averaged over 2010–2020 for the same calendar month (computed in the query) | ✅ (query) | Phase 2 |
| Daily values for a week | `region_daily`: `t2m_max_c`, `t2m_min_c`, `t2m_c`, `precip_mm_day`, `includes_geosit` | ✅ | Phase 5 |
| "Data available through" date | `MAX(date)` from `region_daily` | ✅ | Phase 1 |
| How much of each cell lies in each state | **`cell_state_weights`**: `cell_id, state, region, overlap_m2` for **every** cell–state overlap, not just the largest | **New** reference asset | Phase 2b |
| State value for a day | **`state_daily`**: same columns as `region_daily`, per state, partitioned by month | **New** partitioned asset in `power_monthly_job` (+ one backfill) | Phases 2b, 5 |
| State value for a month | **`state_monthly`**: same columns as `region_monthly`, per state | **New** roll-up (eager) | Phases 2b–4 |

**Why states need their own weights:** `grid_cells` assigns each ~55 km cell to the **one** state it overlaps most. That's fine for regions, but small states and UTs (Delhi, Chandigarh, Puducherry, Goa, Sikkim, Lakshadweep, …) would get few or **no** cells. `cell_state_weights` keeps every overlap, so each state's value is the average of the cells covering it, weighted by how much of each cell lies inside that state. Every state then gets a value. For the smallest UTs it's still a coarse estimate (a few partial cells), and the app says so (`cells` shown in the hover and panel).

**Metric definitions** (shown in the legend):
- **Temperature = mean daily maximum** (`t2m_max_c`, °C): the average of each day's high over the period, area-weighted over the region. Labelled **"Average daily high"**.
- **Precipitation = total rainfall** over the period (`precip_mm`, mm). The week view shows daily rainfall (`precip_mm_day`).

  A month in progress shows the **total so far**, labelled "1–17 Dec (17 of 31 days)" so it isn't mistaken for a dry month.

**"Current" month caveats** (handled in the UI, not hidden):
- The latest available day is usually 1–3 days behind (GEOS-IT), so "current month" means month-to-date, up to the latest day.
- Those days are **preliminary** (`includes_geosit = TRUE`) until MERRA-2 replaces them about a month later. The app shows a "preliminary" badge.
- This only stays current if the **`power_daily_refresh` schedule is ON**. It is currently STOPPED, so turning it on is phase 0.
- "Current" is computed in **Asia/Kolkata**. If the new month has no data yet (the first day or two), the app falls back to the latest month that has data, and says so.

---

## 3. API (grows per phase)

All endpoints are `GET`, return JSON, and validate their inputs against whitelists (Pydantic/`Literal` types):
- metric ∈ {`temperature`, `precipitation`};
- area = `india`, a region (`north` … `central`), or a state slug (`state_key` with spaces as hyphens, e.g. `odisha`, `jammu-and-kashmir`, held in `map_geo.area_key`); validated against the keys loaded at startup;
- year 2010–current; month 1–12;
- `week_start` must be a Monday within range.

| Endpoint | Returns | Phase |
|---|---|---|
| `/api/health` | `ok` (Cloud Run startup probe) | 1 |
| `/api/geo?level=region` | GeoJSON FeatureCollection: 5 regions plus the India outline. Long cache headers and an ETag | 1 |
| `/api/geo?level=state&region=` | GeoJSON for the states of one region (or all states) | 2b |
| `/api/period/current` | `{year, month, data_through, is_fallback}` in IST | 1 |
| `/api/values?metric=&year=&month=&level=region` | per region and India: `value`, `unit`, `days`, `days_in_month`, `complete`, `preliminary`. `year` and `month` default to current | 1 |
| `/api/values?…&level=state&region=` | the same, per state in a region (plus `cells`) | 2b |
| `/api/areas/{area}/summary?metric=&year=&month=` | value, the **2010–2020 normal** for that calendar month, the difference, plus the parent's value (region for a state, India for a region) and India's; for a region, its states | 2a (regions), 2b (states) |
| `/api/period/available` | years and, per year, months with data (to disable the rest in the UI) | 3–4 |
| `/api/weeks?year=&month=` | ISO weeks overlapping the month: `week_start`, label, `available` | 5 |
| `/api/areas/{area}/daily?metric=&week_start=` | 7 days for India, a region or a state: date, value (temperature also has the min and mean), preliminary, `in_month` | 5 |

---

## 4. Design rules that hold for every phase

- **One data module.** `data.py` holds all SQL. Routes call functions such as `region_values(metric, year, month)`, never SQL directly.
- **Parameterised queries only.** User choices go in as BigQuery query parameters, never string formatting. Column choice (metric → `t2m_max_c` / `precip_mm`) comes from a fixed Python mapping, never from user text.
- **Cost guardrails:**
  - every query sets `maximum_bytes_billed` (100 MB);
  - results are cached in memory (`cachetools.TTLCache`, 1 hour). Data changes once a day, so most requests never reach BigQuery.
  - Region shapes are loaded once at startup, and the browser caches them (ETag).
  - Each query reads small tables and bills BigQuery's 10 MB minimum, so cost rounds to $0 inside the free tier.
- **Colour by job:**
  - temperature uses a sequential warm scale;
  - precipitation uses a sequential blue scale;
  - "vs normal" (phase 2) uses a diverging scale centred on 0;
  - a selected region gets a thick outline, never a different fill colour.

  The legend always shows the scale and unit, and a small table repeats the numbers so colour isn't the only way to read them.
- **Always show what period the numbers cover:** dates, days covered and the preliminary flag.
- **State in the URL:** from phase 2 onwards, `?metric=&region=&state=&year=&month=&week=` is kept in the URL (`history.replaceState`), so any view can be bookmarked or shared.
- **Each phase ends deployed:** tests pass, the image is built and pushed, `terraform apply`, then a smoke test through IAP.

---

## 5. Phase 0: prerequisites (small; Dagster + Terraform)

1. **Turn on `power_daily_refresh`** so "current month" stays current. ✅ Done in code: `default_status=RUNNING` in `definitions.py`.
2. **Add the Dagster asset `bq_map_geo` → table `map_geo`** (one table for every shape the map can show):
   ```sql
   CREATE OR REPLACE TABLE nasa_power.map_geo AS
   WITH s AS (SELECT state, state_key, region, geog FROM nasa_power.states)
   SELECT 'india' AS level, 'india' AS area_key, 'India' AS name, CAST(NULL AS STRING) AS region,
          ST_SIMPLIFY(ST_UNION_AGG(geog), 2000) AS geog
   FROM s
   UNION ALL
   SELECT 'region', LOWER(region), region, region, ST_SIMPLIFY(ST_UNION_AGG(geog), 2000)
   FROM s GROUP BY region
   UNION ALL
   SELECT 'state', REPLACE(state_key, ' ', '-'), state, region, ST_SIMPLIFY(geog, 1000)
   FROM s
   ```
   - The API builds the GeoJSON from `geog` (`ST_ASGEOJSON`) once at startup and caches it.
   - It depends on `india_states` and gets the roll-ups' `eager()` automation, so it rebuilds if the boundaries change.
   - Simplifying (about 2 km for India and regions, 1 km for states) keeps every payload to a few hundred KB.
   - Add it to `sql.ROLLUPS`, the tests and `PIPELINE_DETAILS.md`.
   - ✅ Done: `sql.map_geo_ctas` (simplification and `ST_BOUNDINGBOX` per level) and the asset check **`map_geo_quality`** (ERROR severity: exactly 1 India + 5 regions, unique keys, no empty shapes).
3. **Terraform `viz.tf`:**
   - service account `power-viz` and its two BigQuery roles;
   - the Cloud Run service (image variable, scale to zero, max 2 instances, environment variables `GOOGLE_CLOUD_PROJECT`, `BQ_DATASET`, `BQ_LOCATION`, `DISPLAY_TZ=Asia/Kolkata`, startup probe on `/api/health`);
   - **IAP on**, with your account granted `iap.httpsResourceAccessor`, mirroring the webserver's setup.
   - ✅ Done: `terraform/viz.tf`, plus variables `viz_image` (empty → only the service account and its BigQuery roles are created), `viz_iap_members` (default: same as `iap_members`), `viz_max_instances`, `viz_cpu`, `viz_memory`; outputs `viz_service_account`, `viz_url`.

**Done when:** `map_geo` has 1 India + 5 region + ~36 state rows and its check passes, the schedule shows RUNNING with recent ticks, and `terraform apply` has created the `power-viz` service account and its two BigQuery bindings. The service itself follows in phase 1 with the first image.

---

## 6. Phase 1: features 1 and 2, first deploy

**What the user sees:**
- A full-width **map of India** (MapLibre): a plain background, the **5 regions** as filled polygons with white borders (from `map_geo`, `level = 'region'`), the India outline on top, fitted to India's bounds.
- A **metric toggle** (*Temperature* | *Precipitation*); temperature is the default.
- The **regions coloured** for the **current year and month**:
  - "Average daily high, °C" on a warm scale; or
  - "Total rainfall, mm" on a blue scale;

  with a **legend** showing the scale and unit.
- **Hover** tooltip: region, value, days covered, preliminary flag.
- A **header line**: "December 2026 · 1–17 Dec (17 of 31 days) · data through 17 Dec · preliminary". If the month has no data yet, it shows the latest available month and says so.
- A small **table** beside the map: the 5 regions plus India, with value and days.

**Behind it:**
- Endpoints: `/api/health`, `/api/geo?level=region`, `/api/period/current`, `/api/values?level=region`.
- `map.js`: loads the GeoJSON once, then on a metric change fetches `/api/values` and sets `feature-state` per region, so colours change without reloading the shapes.

**Built (2026-12-18):** `viz/`. API: `/api/health`, `/api/geo`, `/api/period/current`, `/api/values`. Frontend: MapLibre 6.22.0 (vendored), a metric toggle kept in `?metric=`, a legend, a values table linked to map hover, and tooltips.
- **Colour scale:** rainfall uses a **square-root** scale. The first screenshots showed one wet region washing the others out on a linear scale.
- **Errors:** BigQuery and credential errors return a clean 502.
- **Tests:** 13 unit and API tests, plus a headless-Chrome smoke test on fake data (no console errors or security-policy violations; toggle, legend and tooltip all work).

**Map rendering fixes (2026-12-18 → 22):**
1. **Long lines and wedges.** `ST_SIMPLIFY` turned small islands and border slivers into lines and points, so every shape was a `GeometryCollection`, which MapLibre fills as wedges.
   - Fixed in the API (`polygons_only`).
   - Fixed at the source: `map_geo` simplifies each part on its own, keeps parts under 100 km² (Lakshadweep) unsimplified, and keeps polygons only. `map_geo_quality` checks this.
2. **Triangle at the Andhra–Odisha–Chhattisgarh junction, at some window sizes.** It came from tiny sliver holes (4–5 km², where state boundaries don't quite meet) that collapse during MapLibre's tile simplification. The API drops holes under 50 km² (`MIN_HOLE_KM2`); real enclaves are larger.
   - Verified with the real shapes at window widths of 1440, 1680, 1920 and 2304.

**Done when:**
- it runs locally in Docker and on Cloud Run behind IAP;
- both metrics display correctly for the current month;
- the values match a hand query of `region_monthly`;
- a repeat load within an hour issues no BigQuery job (check `JOBS_BY_PROJECT`);
- `/docs` lists the endpoints.

## 7. Later phases (each one deploys before the next starts)

### Phase 2a: feature 3, part 1: choose a region
- Pick a region by **clicking it on the map** or from a **Region dropdown**; the two stay in sync. "All India" is the default.
- The chosen region gets a **thick outline, and the map zooms to it** (`fitBounds`). The other regions stay visible but faded.
- A **side panel** (`/api/areas/{region}/summary`) shows:
  - this month's value;
  - the **2010–2020 normal** for the same calendar month and the difference ("+1.2 °C vs normal", "−18% vs normal");
  - India's value for comparison;
  - the states in the region.
- A **breadcrumb** at the top, "India › East", where clicking "India" clears the selection.
- **Done when:** click and dropdown agree, the panel's normal matches a hand query, clearing the selection returns to all regions, and the URL carries `region`.
- **Built (2026-12-22):**
  - Endpoint `/api/areas/{area}/summary`, with the comparison maths in `api/compare.py`.
  - **For a month in progress, rainfall is compared with the normal pro-rated to the days covered** (normal × days ÷ days in month). Otherwise a half-finished month always reads as "much drier than normal". Temperature is an average, so it compares directly.
  - A region can be selected from the map, the dropdown, a table row or `?region=`. Clicking outside India clears the selection.
  - The summary card says "warmer/cooler/wetter/drier than normal" in words; colour is only a hint.
  - Tests: 20 unit and API tests. The browser smoke test covers every selection path with the real region shapes.

### Phase 2b: feature 3, part 2: choose a state
**Data first (Dagster), deployed before the app changes:**
- Reference asset **`bq_cell_state_weights`** → `cell_state_weights`. It uses the same intersection as `grid_cells`, but keeps every cell–state overlap (no "largest wins").
- Partitioned asset **`bq_state_daily`** → `state_daily`. It's added to `power_monthly_job` after `bq_met_daily`, and uses the same area-weighted SQL as `region_daily`, weighted by `overlap_m2`. **One backfill** of all partitions follows (BigQuery queries only, no S3 downloads, so it's quick).
- Roll-up **`bq_state_monthly`** → `state_monthly` (eager, like the other roll-ups).
- The daily schedule then keeps both region and state tables current, with no extra steps.

**App:**
- **Drill-down on the map:**
  - selecting a region (2a) now also **shows its states**, coloured by the metric (`/api/values?level=state&region=…`);
  - **clicking a state selects it**: thick outline; the map stays on the state's region (see *Built* below).
- A **State dropdown** next to the Region dropdown lists the states of the chosen region, or all states grouped by region if no region is chosen. Picking a state from the full list also selects its region. Map and dropdowns stay in sync.
- The **breadcrumb** becomes "India › East › Odisha"; each level is clickable to go back up.
- The **side panel** for a state shows:
  - its value;
  - its 2010–2020 normal for that month and the difference;
  - its region's and India's values for comparison;
  - **cells used**, with a "coarse estimate" note when there are only a few (small UTs).
- **Done when:**
  - every state shows a value (none missing, including the small UTs);
  - a state's value matches a hand query of `state_monthly`;
  - map clicks and both dropdowns agree;
  - the URL carries `state`;
  - going back up via the breadcrumb restores the region and India views.
- **Built (2026-12-30):**
  - Pipeline: `cell_state_weights` (+ check `cell_state_weights_quality`: every state has cells), `state_daily` (partitioned, in `power_monthly_job`) and `state_monthly` (eager roll-up). Deploy and backfill steps are in `PIPELINE_DETAILS.md`.
  - API: `/api/areas` (lists for the pickers), `/api/geo?level=state[&region=]`, `/api/values?…&level=state[&region=]`, and `/api/areas/{state}/summary` with the parent region's value, India's value, `cells`, and `coarse` (3 cells or fewer).
  - States get **their own colour scale within the region**, so the differences between neighbours show. The legend says "Colours span East's states".
  - **Change from the plan: choosing a state keeps the map on its region instead of zooming to the state.** Zooming to Chandigarh (~10 km across) filled the screen with one colour and hid the neighbours. Now the sibling states stay clickable, and the selection is shown by the outline and by fading the others.
  - With a region chosen, the table shows India, the region, then its states (small ones marked ≈). The State dropdown lists that region's states; with no region, it lists all states grouped by region.
  - Tests: 23 unit and API tests. The browser smoke test covers state selection from the map, the dropdown, the table, the breadcrumb and `?state=`, and the coarse note. It uses rectangle stand-in shapes; the real state shapes are to be checked after deploy.

### Phase 3: feature 4, choose a year
- A **year dropdown**, 2010 → current year, default **current year**. The map (regions or states), table and panel follow it. Until phase 4, the month is the current calendar month (or the latest available month for the current year).
- `/api/period/available` drives which years exist.
- **Done when:** changing the year updates every view and the URL carries `year`.

### Phase 4: feature 5, choose a month
- A **month dropdown**, default **current month**. Months with no data (the future, or before 2010-01) are disabled.
- A complete month shows the full-month value. The current month shows month-to-date, with the labels from §2.
- **Done when:** every year/month combination either shows data or a clear "no data yet", and the URL carries `month`.

### Phase 5: feature 6, choose a week and see daily variation
- **Week picker** (`/api/weeks`): the **ISO weeks (Monday–Sunday)** that overlap the selected month, labelled e.g. "Mon 1 Dec – Sun 7 Dec".
  - Weeks entirely in the future are disabled.
  - A week that runs past the start or end of the month still shows all 7 days, with the out-of-month days visibly marked.
- **Chart under the map** (Chart.js, from `/api/areas/{area}/daily`) for the chosen **state**, else the chosen region, else India:
  - **Temperature:** the **daily high** as the main line, a shaded band from **daily low to daily high**, and the daily mean as a thin dashed line.
  - **Precipitation:** daily rainfall as **bars**, with the week total in the title.
  - Preliminary days are marked, and days not yet published are shown as gaps, not zeros.
  - Switching the metric redraws the chart from cached data.
- **Done when:** the 7 values match `region_daily` / `state_daily`, partial and month-spanning weeks render correctly, and the URL carries `week`.

---

## 8. Decisions (agreed 2026-12-18)

| # | Decision | Choice |
|---|---|---|
| 1 | Who can reach the app | **Behind IAP**: Google sign-in at the edge, no login code in the app; only listed accounts get in |
| 2 | App framework | **FastAPI** (JSON API + static files) with a **vanilla JS frontend: MapLibre GL JS** for the map and **Chart.js** for the week chart; no build step for now |
| 3 | Week definition | **ISO weeks, Monday–Sunday**, overlapping the chosen month |
| 4 | Temperature on the map | **Mean daily maximum** (`t2m_max_c`), labelled "Average daily high" |
| 5 | Where the code lives | `dagster-option-a/viz/` (shares Terraform, Artifact Registry and conventions) |
| 6 | Feature 3 scope | **Region or state**, as a drill-down India → region → state. State values are weighted by every cell–state overlap (`cell_state_weights`), so small states and UTs get values too |

---

## 9. Testing, local development and cost

- **Tests:**
  - `test_periods.py`: IST "current", the fallback month, ISO weeks for any month including year boundaries (e.g. week 1 of 2027 starts Mon 4 Jan; Mon 28 Dec 2026 belongs to week 53 of 2026), partial weeks;
  - `test_data.py`: SQL builders and the data layer against a fake BigQuery client returning fixture rows;
  - `test_api.py`: FastAPI `TestClient` for status codes, validation errors (422 on a bad metric, region or week) and response shapes.
- **Frontend check:** a quick Playwright smoke test (page loads, map canvas renders, toggling the metric changes the legend), added in phase 1.
- **Local development:** `scripts/dev_viz_docker.sh`, the same pattern as `dev_power_docker.sh`: builds the image, mounts ADC credentials, serves on `localhost:8080` with live-mounted `api/` and `static/`, and reads from `nasa_power` (read-only).
- **Cost estimate:** the one-off `state_daily` backfill is about 200 small query jobs (a few cents at most, likely inside the free tier). Cloud Run scales to zero, so it's close to $0 when idle; IAP is free for this use. BigQuery queries are cached and bill about 10 MB each, well inside the 1 TiB free tier.
