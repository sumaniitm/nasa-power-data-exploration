---
tags: [gcp, bigquery, data-studio, looker-studio, nasa-power, visualisation]
created: 2026-12-11
updated: 2026-12-11
status: ready to build
---

# Data Studio dashboard on BigQuery custom queries: India temperature & rainfall

Back to [[00 - Dagster on GCP (Index)]] · Data: [[06 - NASA POWER India Pipeline Design]] · The SQL here builds on [[07 - BigQuery Learning Exercises (India Temperature & Rainfall)|note 07]]

> [!info] Data Studio = the former Looker Studio. No Looker instance needed
> Google renamed Looker Studio back to **Data Studio** in April 2026; the URL is `datastudio.google.com`. It is free and needs only a Google account with access to the BigQuery project. **Looker (Google Cloud core)** is a different, paid enterprise BI product that you provision as an instance in the console. This dashboard does **not** need it, so don't create one.

**Approach:** every Data Studio data source is a **BigQuery custom query** over the Dagster-built tables in `nasa_power`. No extra tables are needed, nothing expires, and the SQL stays in this note where it can be versioned and reviewed.

**Trade-off:** each chart runs its query against BigQuery when its cache expires. The tables are tiny, so this costs next to nothing (§6), but it is the thing to watch at scale.

## 1. What you'll build

| Page | Charts | Data source |
|---|---|---|
| **1. Through the years** | India temperature anomaly with trend line; regions compared; annual rainfall with 3-year average | DS1 `annual` |
| **2. Through the months** | Seasonal cycle (selected years vs 2010–2020 average) for temperature and rainfall; year × month anomaly heatmap | DS2 `seasonal`, DS3 `monthly_anomaly` |
| **3. Monsoon** | Cumulative June–September rainfall curves; monsoon share of annual rain | DS4 `monsoon_progress`, DS1 |
| **4. Where** | Map of change per grid cell; state choropleth | DS6 `cell_change_map`, DS7 `state_map` |
| **5. Extremes** | Hot days and heavy-rain days per year | DS5 `extremes` |

## 2. Rules for SQL inside Data Studio

Data Studio wraps a custom query as a subquery and applies chart dimensions, metrics and filters around it. So:
- **No trailing `;`**, and don't end the query with a `--` comment. Use `/* … */` for comments.
- **No `ORDER BY`**: charts sort themselves.
- **Fully qualify tables** (`` `dagster-explore-dev.nasa_power.…` ``) so the query works whatever billing project you pick.
- **Give time a real `DATE`:**
  - years → `DATE(year, 1, 1)`, set to type *Year* in Data Studio;
  - months → the `month` DATE, set to type *Year Month*.
- **Month-of-year labels sort alphabetically**, so they carry the number: `FORMAT_DATE('%m %b', month)` gives `01 Jan`…`12 Dec`.
- **Ratios stay ratios** (0.12, not 12) and get field type **Percent**.
- **`region` includes `India`.** Any chart without a region filter or breakdown mixes India with the five regions. Every page gets a region control.
- **Parameters:**
  - `@DS_START_DATE` / `@DS_END_DATE` arrive as `'YYYYMMDD'` strings, so parse them with `PARSE_DATE('%Y%m%d', …)`. They push the report's date range *into* the SQL, so BigQuery prunes partitions.
  - Custom parameters (e.g. `@window_years`) become report controls.
  - Parameter names are case-sensitive; the standard ones are uppercase.

**Testing a query before pasting it** (BigQuery Studio can't set named parameters): either swap the parameters for literals while testing, or run it with the CLI:
```bash
bq query --nouse_legacy_sql --location=us-central1 \
  --parameter=DS_START_DATE::20100101 --parameter=DS_END_DATE::20251231 \
  --parameter=window_years:INT64:5 < query.sql
```

## 3. Create the report and the data sources

1. Go to `datastudio.google.com` → **Create → Report** → **BigQuery** → **CUSTOM QUERY**.
2. **Billing project:** `dagster-explore-dev`.
3. Paste the DS1 SQL from §4 and click **Add**. Rename the data source `annual` (Resource → Manage added data sources → Edit).
4. Add the others via **Resource → Manage added data sources → Add a data source → BigQuery → Custom query**, one per §4 block.
5. For DS3 and DS5, tick **Enable date range parameters** below the editor.
6. For DS6, click **Add parameter**: name `window_years`, type *Number (whole)*, default `5`, *Allow to be modified in reports* ticked.
7. In each data source's field list, apply the settings listed under its SQL (types and default aggregation).
8. **Data freshness:** leave the BigQuery default (12 hours). Dagster refreshes the tables daily at 07:30 IST, so nothing fresher is needed.

## 4. The data sources

### DS1 `annual`: one row per region × complete year
Feeds page 1, plus the monsoon-share chart on page 3.
```sql
SELECT
  DATE(a.year, 1, 1) AS year_start,
  a.region,
  a.t2m_c,
  a.t2m_max_c,
  a.t2m_min_c,
  a.hottest_day_t2m_max_c,
  an.t2m_anomaly_c,
  an.t2m_max_anomaly_c,
  an.t2m_min_anomaly_c,
  a.precip_mm,
  an.precip_anomaly_mm,
  an.precip_anomaly_pct,
  AVG(a.precip_mm) OVER w3 AS precip_3yr_avg_mm,
  AVG(an.t2m_anomaly_c) OVER w5 AS t2m_anomaly_5yr_avg_c,
  ms.jjas_precip_mm,
  SAFE_DIVIDE(ms.jjas_precip_mm, a.precip_mm) AS jjas_share_pct
FROM `dagster-explore-dev.nasa_power.region_annual` AS a
JOIN `dagster-explore-dev.nasa_power.region_annual_anomaly` AS an
  ON an.year = a.year AND an.region = a.region
LEFT JOIN `dagster-explore-dev.nasa_power.region_monsoon` AS ms
  ON ms.year = a.year AND ms.region = a.region AND ms.complete
WHERE a.complete
WINDOW
  w3 AS (PARTITION BY a.region ORDER BY a.year ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
  w5 AS (PARTITION BY a.region ORDER BY a.year ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)
```
**Field settings:**
- `year_start` → Date & Time → *Year*;
- `precip_anomaly_pct` and `jjas_share_pct` → *Percent*;
- every metric → default aggregation **Average**. With one row per region and year, Average equals the value; if someone forgets the region filter, Average fails more gracefully than Sum.

### DS2 `seasonal`: the average year vs any year
Feeds page 2. It returns one series per year plus the 2010–2020 average, so a **`series` filter control** picks what to compare.
```sql
WITH m AS (
  SELECT
    region,
    month,
    EXTRACT(YEAR FROM month) AS year,
    EXTRACT(MONTH FROM month) AS month_num,
    FORMAT_DATE('%m %b', month) AS month_label,
    t2m_c, t2m_max_c, t2m_min_c, precip_mm
  FROM `dagster-explore-dev.nasa_power.region_monthly`
  WHERE complete
)
SELECT
  region, month_num, month_label,
  'Average 2010-2020' AS series,
  AVG(t2m_c) AS t2m_c,
  AVG(t2m_max_c) AS t2m_max_c,
  AVG(t2m_min_c) AS t2m_min_c,
  AVG(precip_mm) AS precip_mm,
  MIN(precip_mm) AS precip_min_mm,
  MAX(precip_mm) AS precip_max_mm
FROM m
WHERE year BETWEEN 2010 AND 2020
GROUP BY region, month_num, month_label
UNION ALL
SELECT
  region, month_num, month_label,
  CAST(year AS STRING) AS series,
  t2m_c, t2m_max_c, t2m_min_c, precip_mm,
  NULL AS precip_min_mm, NULL AS precip_max_mm
FROM m
```
**Field settings:** `month_num` → dimension (not a metric); metrics → **Average**.

### DS3 `monthly_anomaly`: each month vs its own calendar-month baseline
Feeds the page 2 heatmap. **Enable date range parameters.** The baseline is computed *before* the date filter, so narrowing the report's dates never changes the baseline.
```sql
WITH m AS (
  SELECT
    region,
    month,
    EXTRACT(YEAR FROM month) AS year,
    EXTRACT(MONTH FROM month) AS month_num,
    t2m_c, t2m_max_c, precip_mm
  FROM `dagster-explore-dev.nasa_power.region_monthly`
  WHERE complete
),
clim AS (
  SELECT region, month_num,
    AVG(t2m_c) AS base_t2m_c,
    AVG(t2m_max_c) AS base_t2m_max_c,
    AVG(precip_mm) AS base_precip_mm
  FROM m
  WHERE year BETWEEN 2010 AND 2020
  GROUP BY region, month_num
)
SELECT
  m.region,
  m.month,
  CAST(m.year AS STRING) AS year_label,
  FORMAT_DATE('%m %b', m.month) AS month_label,
  m.t2m_c,
  m.t2m_c - c.base_t2m_c AS t2m_anomaly_c,
  m.t2m_max_c - c.base_t2m_max_c AS t2m_max_anomaly_c,
  m.precip_mm,
  m.precip_mm - c.base_precip_mm AS precip_anomaly_mm,
  SAFE_DIVIDE(m.precip_mm, c.base_precip_mm) - 1 AS precip_anomaly_pct
FROM m
JOIN clim AS c
  ON c.region = m.region AND c.month_num = m.month_num
WHERE m.month BETWEEN DATE_TRUNC(PARSE_DATE('%Y%m%d', @DS_START_DATE), MONTH)
                  AND PARSE_DATE('%Y%m%d', @DS_END_DATE)
```
**Field settings:**
- `month` → *Year Month*;
- `precip_anomaly_pct` → *Percent*;
- metrics → **Average**.

### DS4 `monsoon_progress`: cumulative June–September rainfall
Feeds page 3. One curve per year plus the 2010–2020 average curve.
```sql
WITH d AS (
  SELECT
    region,
    EXTRACT(YEAR FROM date) AS year,
    DATE_DIFF(date, DATE(EXTRACT(YEAR FROM date), 6, 1), DAY) + 1 AS day_of_season,
    SUM(precip_mm_day) OVER (
      PARTITION BY region, EXTRACT(YEAR FROM date) ORDER BY date
    ) AS cumulative_mm
  FROM `dagster-explore-dev.nasa_power.region_daily`
  WHERE EXTRACT(MONTH FROM date) BETWEEN 6 AND 9
)
SELECT region, CAST(year AS STRING) AS series, day_of_season, cumulative_mm
FROM d
UNION ALL
SELECT region, 'Average 2010-2020' AS series, day_of_season, AVG(cumulative_mm) AS cumulative_mm
FROM d
WHERE year BETWEEN 2010 AND 2020
GROUP BY region, day_of_season
```
**Field settings:** `day_of_season` → dimension (Number); `cumulative_mm` → **Average**.

### DS5 `extremes`: hot days and heavy-rain days per year
Feeds page 5. This is the only query on the big `met_daily` table, so **enable date range parameters**: the `date` filter prunes partitions. `GROUPING SETS` adds an all-India row in the same pass.
```sql
WITH d AS (
  SELECT
    DATE_TRUNC(date, YEAR) AS year_start,
    date, region, cell_id, t2m_max, prectotcorr
  FROM `dagster-explore-dev.nasa_power.met_daily`
  WHERE date BETWEEN PARSE_DATE('%Y%m%d', @DS_START_DATE)
                 AND PARSE_DATE('%Y%m%d', @DS_END_DATE)
)
SELECT
  year_start,
  IFNULL(region, 'India') AS region,
  COUNT(DISTINCT date) AS days_covered,
  SAFE_DIVIDE(COUNTIF(t2m_max >= 40), COUNT(DISTINCT cell_id)) AS days_ge_40c_per_cell,
  SAFE_DIVIDE(COUNTIF(t2m_max >= 45), COUNT(DISTINCT cell_id)) AS days_ge_45c_per_cell,
  SAFE_DIVIDE(COUNTIF(prectotcorr >= 64.5), COUNT(DISTINCT cell_id)) AS heavy_rain_days_per_cell,
  SAFE_DIVIDE(COUNTIF(prectotcorr >= 115.6), COUNT(DISTINCT cell_id)) AS very_heavy_rain_days_per_cell
FROM d
GROUP BY GROUPING SETS ((year_start, region), (year_start))
```
**Field settings:** `year_start` → *Year*; metrics → **Average**. The rainfall thresholds are IMD's "heavy" (≥ 64.5 mm) and "very heavy" (≥ 115.6 mm). Cell means smooth out local extremes, so read these numbers as a trend, not as station counts.

### DS6 `cell_change_map`: first N years vs last N complete years, per grid cell
Feeds page 4. **Add the `window_years` parameter** (Number, default 5). Cells are clipped to a simplified India outline.
```sql
WITH bounds AS (
  SELECT MAX(year) AS last_year
  FROM `dagster-explore-dev.nasa_power.cell_annual`
  WHERE days >= 365
),
change AS (
  SELECT
    c.cell_id,
    ANY_VALUE(c.state) AS state,
    ANY_VALUE(c.region) AS region,
    ANY_VALUE(b.last_year) AS last_year,
    AVG(IF(c.year > b.last_year - @window_years, c.t2m_c, NULL))
      - AVG(IF(c.year < 2010 + @window_years, c.t2m_c, NULL)) AS t2m_change_c,
    SAFE_DIVIDE(
      AVG(IF(c.year > b.last_year - @window_years, c.precip_mm, NULL)),
      AVG(IF(c.year < 2010 + @window_years, c.precip_mm, NULL))) - 1 AS precip_change_pct,
    ANY_VALUE(c.cell_geog) AS cell_geog
  FROM `dagster-explore-dev.nasa_power.cell_annual` AS c
  CROSS JOIN bounds AS b
  WHERE c.year <= b.last_year
  GROUP BY c.cell_id
),
india AS (
  SELECT ST_SIMPLIFY(ST_UNION_AGG(geog), 1000) AS geog
  FROM `dagster-explore-dev.nasa_power.states`
)
SELECT
  ch.cell_id,
  ch.state,
  ch.region,
  ch.t2m_change_c,
  ch.precip_change_pct,
  FORMAT('%d-%d vs %d-%d', 2010, 2009 + @window_years, ch.last_year - @window_years + 1, ch.last_year) AS comparison,
  ST_INTERSECTION(ch.cell_geog, india.geog) AS geog
FROM change AS ch
CROSS JOIN india
```
**Field settings:**
- `geog` → Geo → **Geospatial**;
- `cell_id` → dimension (Text, so it isn't summed);
- `precip_change_pct` → *Percent*.

### DS7 `state_map`: state averages and temperature trend
Feeds page 4. Uses area weights (the same `india_m2` the pipeline uses), and `ST_SIMPLIFY` keeps the polygons under the map's vertex limit.
```sql
WITH state_year AS (
  SELECT
    c.state,
    c.year,
    SUM(c.precip_mm * g.india_m2) / SUM(g.india_m2) AS precip_mm,
    SUM(c.t2m_c * g.india_m2) / SUM(g.india_m2) AS t2m_c
  FROM `dagster-explore-dev.nasa_power.cell_annual` AS c
  JOIN `dagster-explore-dev.nasa_power.grid_cells` AS g
    ON g.cell_id = c.cell_id
  WHERE c.days >= 365
  GROUP BY c.state, c.year
),
state_stats AS (
  SELECT
    state,
    AVG(precip_mm) AS mean_annual_precip_mm,
    AVG(t2m_c) AS mean_t2m_c,
    10 * COVAR_SAMP(year, t2m_c) / VAR_SAMP(year) AS t2m_trend_c_per_decade,
    10 * COVAR_SAMP(year, precip_mm) / VAR_SAMP(year) AS precip_trend_mm_per_decade,
    COUNT(*) AS years
  FROM state_year
  GROUP BY state
)
SELECT
  s.state,
  s.region,
  st.mean_annual_precip_mm,
  st.mean_t2m_c,
  st.t2m_trend_c_per_decade,
  st.precip_trend_mm_per_decade,
  st.years,
  ST_SIMPLIFY(s.geog, 500) AS geog
FROM state_stats AS st
JOIN `dagster-explore-dev.nasa_power.states` AS s
  ON s.state = st.state
```
**Field settings:**
- `geog` → **Geospatial**;
- `state` → Text;
- `years` → dimension or Average.

Very small UTs may be missing, because each cell goes to the state it overlaps most (see note 07, Ex 13).

## 5. Build the pages

**Report-wide setup (do once):**
- **Theme and layout → Theme → Customize:** give each region a fixed colour (India dark grey, North, South, East, West, Central each its own hue), then on each chart use **Style → Color by → Dimension values**. A region keeps its colour on every chart, whatever is filtered.
- Put the controls in **one row at the top** of each page: region, plus date range or series where noted.
- Controls on a page filter charts from other data sources when the field has the same name/ID. All data sources use `region`, so one region control works across a page. If a chart ignores the control, check that its field ID is `region`.

### Page 1: Through the years (DS1)
| Element | Setup |
|---|---|
| Region control | Drop-down list on `region`, **single select**, default `India` |
| **Temperature anomaly** | *Time series*: dimension `year_start`; metrics `t2m_anomaly_c` and `t2m_anomaly_5yr_avg_c`. Style: **Trendline → Linear** on the first series; turn on a reference line at 0. Title: "°C vs 2010–2020" |
| **Regions compared** | *Time series*: dimension `year_start`, breakdown `region`, metric `t2m_anomaly_c`. Add a chart-level filter excluding `India`, so this chart shows only the five regions. Chart interactions (cross-filtering) off |
| **Annual rainfall** | *Combo chart*: dimension `year_start`; metric 1 `precip_mm` as **bars**, metric 2 `precip_3yr_avg_mm` as a **line**, both on the **left axis** (same mm unit; never a right axis) |
| **Rainfall anomaly** | *Column chart*: `year_start` × `precip_anomaly_pct`, with conditional colour: ≥ 0 blue, < 0 brown |

### Page 2: Through the months (DS2, DS3)
| Element | Setup |
|---|---|
| Region control | Single select, default `India` |
| Series control | Drop-down on `series` (DS2), **multi-select**, default `Average 2010-2020` plus the latest complete year |
| **Seasonal temperature** | *Line chart*: dimension `month_label` (sort ascending), breakdown `series`, metric `t2m_c` |
| **Seasonal rainfall** | *Column chart*: dimension `month_label`, breakdown `series`, metric `precip_mm`. Stack it **under** the temperature chart rather than adding a second axis |
| Date range control | Default **custom: 1 Jan 2010 → 31 Dec of last year**. It drives DS3's `@DS_START_DATE` / `@DS_END_DATE` |
| **Heatmap** | *Pivot table*: row dimension `year_label`, column dimension `month_label`, metric `t2m_anomaly_c` (Average, 1 decimal). Style: **conditional formatting → colour scale** with min blue, midpoint grey/white at **0**, max red, symmetric limits (e.g. −2 to +2 °C). If your version only offers a one-colour heatmap, use two rules instead: ≥ 0 red, < 0 blue |
| Rainfall heatmap (optional) | Same, with `precip_anomaly_mm` and brown (dry) → grey → teal (wet) |

### Page 3: Monsoon (DS4, DS1)
| Element | Setup |
|---|---|
| Region control | Single select, default `India` |
| Series control | Multi-select on `series` (DS4), default `Average 2010-2020` plus the latest year |
| **Monsoon progress** | *Line chart*: dimension `day_of_season` (sort ascending), breakdown `series`, metric `cumulative_mm`. Average in grey, the selected year in a strong colour |
| **Monsoon share** | *Column chart* (DS1): `year_start` × `jjas_share_pct` |
| **Monsoon total** | *Column chart* (DS1): `year_start` × `jjas_precip_mm`, with a reference line at the 2010–2020 average |

### Page 4: Where (DS6, DS7)
| Element | Setup |
|---|---|
| Window control | *Input box* or *slider* control on the `window_years` parameter (1–8) |
| **Warming map** | *Google Maps → Filled map* (DS6): Geospatial field `geog`, location `cell_id`, colour metric `t2m_change_c`. Style: **diverging** colours (min blue, mid grey at 0, max red); set **Max number of polygon vertices** to 1,000,000. Tooltip: `state`, `comparison` |
| Rainfall change map | Same chart, colour metric `precip_change_pct`, brown → grey → teal |
| **State map** | *Filled map* (DS7): Geospatial `geog`, location `state`, colour metric `mean_annual_precip_mm` with a **sequential** single hue (light → dark blue) |
| State trend table | *Table* (DS7): `state`, `region`, `t2m_trend_c_per_decade`, `precip_trend_mm_per_decade`, sorted descending, with bars |

### Page 5: Extremes (DS5)
| Element | Setup |
|---|---|
| Date range control | Default **1 Jan 2010 → 31 Dec of last year**. It prunes `met_daily` partitions |
| Region control | Single select, default `India` |
| **Hot days** | *Column chart*: `year_start` × `days_ge_40c_per_cell`; a second chart for `days_ge_45c_per_cell` |
| **Heavy-rain days** | *Column chart*: `year_start` × `heavy_rain_days_per_cell` and `very_heavy_rain_days_per_cell` (grouped, not stacked) |
| Coverage note | A scorecard showing `days_covered` (Max), so a partial year is obvious |

## 6. Cost and caching
- **Every chart is its own query.** Data Studio caches per chart for the data source's freshness window (12 hours by default). A refresh, a new filter value or an expired cache runs the SQL again.
- **What a query costs here:**
  - DS1–DS4 and DS6–DS7 read roll-up tables of a few hundred to ~19k rows, but on-demand billing has a **10 MB minimum per table referenced**. A chart over a two-table join therefore bills about 20 MB. A full five-page load (about 20 charts) bills a few hundred MB, so the 1 TiB monthly free tier covers thousands of loads.
  - **DS5** reads `met_daily` (a few hundred MB across the whole date range). It's the one to narrow with the date range control. If page 5 becomes popular, persist it as a roll-up table (§8).
- **See what Data Studio actually ran:** queries run under your identity, so the Ex 3 audit query in note 07 (`JOBS_BY_PROJECT`) shows them with bytes billed.
- **Credentials:** data sources default to *owner's credentials*. Anyone you share the report with queries through your access, billed to `dagster-explore-dev`. That's fine for sharing with a team; switch to *viewer's credentials* if viewers should need their own BigQuery access.

## 7. Checks once it's built
- [ ] Page 1, India: anomalies sit around 0 for 2010–2020 (by construction), and the trend line's direction matches note 07 Ex 5.
- [ ] Page 2: the average temperature peaks in May–June, before the rainfall peak in July–August. The South shows extra October–December rain.
- [ ] Page 3: the India average curve finishes in the same ballpark as IMD's ~87 cm June–September long-period average (a reanalysis, so expect a broadly similar total, not a match).
- [ ] Page 4: the map draws every cell. If cells are missing, raise the vertex limit or increase `ST_SIMPLIFY`'s tolerance.
- [ ] Page 5: changing the date range changes the bytes billed for DS5's query in `JOBS_BY_PROJECT` (pruning at work).

## 8. When to move a query into the pipeline
Custom queries are right while the dashboard is evolving. Promote a data source to a Dagster-built table (a new entry in `app/power_pipeline/sql.py` `ROLLUPS`, refreshed by `power_rollups_automation`) when any of these apply:
- it is slow;
- it reads a big table (DS5);
- several reports need it;
- you want it tested and versioned with the pipeline.

The Data Studio data source then becomes a plain table connection, with no SQL in the report.
