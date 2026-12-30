# India Weather Explorer (`viz/`)

A web app over the NASA POWER tables in BigQuery `nasa_power`. It's one Cloud Run service (`power-viz`) behind IAP, with no login code in the app.
- **Backend:** FastAPI, a small JSON API under `/api`, with OpenAPI docs at `/docs`.
- **Frontend:** plain HTML and JS modules with **MapLibre GL JS 6.22.0**, vendored in `static/vendor/`. There's no build step, no basemap tiles and no third-party requests.

Plan and phases: note **09 - India Weather Explorer App Plan** in the vault. **Phase 1** shows the India map, with regions coloured by **average daily high** or **total rainfall** for the current month. **Phase 2a** adds choosing a region (map click, dropdown, table row or `?region=`): the map zooms and fades the other regions, and a summary card compares the month with its 2010–2020 normal. **Phase 2b** adds states: a chosen region shows its states coloured on their own scale, and a state can be chosen from the map, the State dropdown, the table or `?state=` (India › Region › State). Its card shows the state's normal plus its region's and India's values, and flags a **coarse estimate** when the state rests on 3 grid cells or fewer.

## Layout
```
api/        main.py (app, security headers, error handling) · routes.py (endpoints) · data.py (all BigQuery SQL) · compare.py (vs-normal maths)
            periods.py (IST "current", coverage labels) · models.py (response schemas) · settings.py (env vars)
static/     index.html · app.js (state, legend, table) · map.js (MapLibre layers) · styles.css · vendor/maplibre-gl/
tests/      unit + API tests (fake BigQuery) · serve_fake.py (app on fake data) · smoke_browser.py (headless Chrome)
```

## API (phases 1–2b)
| Endpoint | Returns |
|---|---|
| `GET /api/health` | `{"status": "ok"}`. Startup probe; no BigQuery call |
| `GET /api/geo?level=region` | GeoJSON: India outline + 5 regions (from `map_geo`), with an ETag |
| `GET /api/geo?level=state[&region=]` | Phase 2b. GeoJSON: the states/UTs, optionally one region's (e.g. `region=east`) |
| `GET /api/areas` | Phase 2b. India, the 5 regions and all 36 states/UTs (key, name, level, region) for the pickers |
| `GET /api/period/current` | The month shown by default (IST), `data_through`, `is_fallback` |
| `GET /api/values?metric=temperature\|precipitation[&year=&month=]` | Per region + India: value, days, preliminary; period coverage |
| `GET /api/values?…&level=state[&region=]` | Phase 2b. Per state (from `state_monthly`): value, days, preliminary, region, grid cells |
| `GET /api/areas/{area}/summary?metric=…[&year=&month=]` | `area` = `india`, a region or (phase 2b) a state key such as `odisha`. Value vs the **2010–2020 normal** for that calendar month (rainfall in a partial month is compared pro-rata), India's value, the region's states; for a state also its region and value, grid cells and a `coarse` flag |

Guardrails:
- queries are parameterised, capped at 100 MB billed, and labelled `app=power-viz`, so you can find them in `JOBS_BY_PROJECT` with `WHERE labels.key = 'app'`;
- results are cached in memory for 1 hour;
- BigQuery and credential errors come back as a clean `502`, with the details in Cloud Logging.

## Run locally (Docker, real data, read-only)
```bash
gcloud auth application-default login           # once
./scripts/dev_viz_docker.sh dagster-explore-dev  # http://localhost:8080, docs at /docs
```
`api/` and `static/` are mounted live. Python changes reload the server; for static changes, refresh the browser.

## Tests
```bash
cd viz && pip install -r requirements-dev.txt && python -m pytest
# browser smoke test on fake data (needs: playwright install chromium)
python -m tests.serve_fake &  python -m tests.smoke_browser /tmp/smoke ; kill %1
```

## Deploy
```bash
./scripts/build_and_push_viz.sh dagster-explore-dev us-central1
# paste the printed  viz_image = "…@sha256:…"  into terraform/terraform.tfvars
cd terraform && terraform plan && terraform apply
terraform output viz_url
```
Access uses the same IAP accounts as the Dagster UI (`iap_members`), unless `viz_iap_members` is set.
