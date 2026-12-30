---
tags: [gcp, bigquery, nasa-power, learning, visualisation]
created: 2026-12-07
updated: 2026-12-07
status: in progress
---

# BigQuery learning exercises: India temperature & rainfall trends

Back to [[00 - Dagster on GCP (Index)]] · Data comes from [[06 - NASA POWER India Pipeline Design]] (dataset `nasa_power`, `us-central1`)

**Goal:** learn BigQuery hands-on while building towards one outcome: **seeing how rainfall and temperature across India change through the years and through the months**. Each exercise teaches one BigQuery concept and produces a query, or a small table, that feeds a chart. By the end you have every piece of the dashboard in §1.

## 0. How to use this note

**Where to run.** Use **BigQuery Studio** (Console → BigQuery) with project `dagster-explore-dev` selected. Table names below are dataset-qualified (`nasa_power.region_annual`), so they resolve against the selected project. From the terminal, the same SQL runs with `bq query --nouse_legacy_sql --location=us-central1 '…'`.

**Guardrails (do this first).**
- In the editor, open **More → Query settings → Advanced options → Maximum bytes billed** and set `1000000000` (1 GB). A query that would scan more fails *before* it costs anything. The CLI equivalent is `--maximum_bytes_billed=1000000000`.
- Price context (on-demand, `us-central1`, Dec 2026): the **first 1 TiB of query processing per month is free**, then **$6.25 per TiB**. The minimum charge is **10 MB per table referenced** and per query. The whole `nasa_power` dataset is under 1 GB, so every exercise here fits comfortably in the free tier, but the exercises still measure bytes because that is the habit that matters at scale.
- Scratch objects go in **`nasa_power_dev`**, where tables expire after 7 days (set in Terraform). Leave `nasa_power` to Dagster. Anything worth keeping gets promoted into the pipeline (see §8).

**Data conventions you'll meet everywhere.**
| Thing | Meaning |
|---|---|
| `region` | `North` / `South` / `East` / `West` / `Central`, **plus `India`** (the whole country) in every `region_*` table. Filter it in or out deliberately. |
| `complete` | The period has every day (month: all days; year: ≥ 365; monsoon: 122). **2026 is incomplete**, so filter `complete` for trends. |
| `includes_geosit` | Some days are preliminary GEOS-IT; MERRA-2 replaces them about a month later. |
| Temperatures | °C, area-weighted daily means; `t2m_max_c` / `t2m_min_c` are the means of daily max/min. |
| Rainfall | `precip_mm_day` (daily mean rate) in `region_daily`; `precip_mm` (**total** for the period) in monthly, annual and monsoon tables. |
| Baseline | Anomalies use **2010–2020** (built into `region_annual_anomaly`). That is short by climate standards: treat trends as *descriptive*, not significant. |

Every exercise follows the same shape: **Concept → Task → Hint → folded Solution → Visualise**. Try the task before opening the solution.

## 1. The visual target

The six charts this note builds towards. Exercises are tagged with the chart they feed.

| # | Chart | Question it answers | Fed by |
|---|---|---|---|
| **V1** | Annual temperature anomaly by region (small multiples, one panel per region) | Is India warming, and is it the same everywhere? | Ex 5, 7 |
| **V2** | Annual rainfall with a 3-year moving average | Wet years, dry years, and any drift? | Ex 6, 7 |
| **V3** | Seasonal cycle: mean monthly temperature and rainfall per region (two separate charts, never a dual axis) | What does a "normal" year look like in each region? | Ex 8 |
| **V4** | Year × month heatmap of anomalies ("warming stripes" in 2-D) | Which *months* are changing most? | Ex 9 |
| **V5** | Monsoon cumulative-rainfall curves (one line per year, June → September) | Was this monsoon early, late, weak or strong? | Ex 10 |
| **V6** | Maps: change per grid cell, and state averages | *Where* is it changing? | Ex 12, 13 |

---

## Part A: Under the hood (how the data is stored and what it costs)

### Ex 1: Explore the dataset with `INFORMATION_SCHEMA`
**Concept:** BigQuery describes itself in SQL. *Dataset-qualified* views (`nasa_power.INFORMATION_SCHEMA.…`) cover one dataset; *region-qualified* views (`` `region-us-central1`.INFORMATION_SCHEMA.… ``) cover the whole project in that location.

**Task:**
1. List every table in `nasa_power` with its type and DDL.
2. Show which column of `met_daily` is the partitioning column and what order the clustering columns are in.
3. Show the 12 most recent partitions of `met_daily` with row counts and size.
4. Compare **logical** and **physical** (compressed) bytes for each table.

**Hint:** `TABLES`, `COLUMNS`, `PARTITIONS` are dataset-qualified; `TABLE_STORAGE` is region-qualified.

> [!warning] Gotcha: project **Owner** can't query `TABLE_STORAGE`
> Region-qualified storage views need `bigquery.tables.get` and `bigquery.tables.list` **at project level**. The basic Owner role doesn't satisfy that check: owners reach tables through each dataset's access list instead. The symptom is *"Access Denied … `region-us-central1.INFORMATION_SCHEMA.TABLE_STORAGE` … bigquery.tables.getData"*, while `JOBS_BY_PROJECT` works fine. Fix: grant yourself **BigQuery Metadata Viewer** on the project (metadata only, no table data):
> ```bash
> gcloud projects add-iam-policy-binding dagster-explore-dev \
>   --member="user:$(gcloud config get-value account)" \
>   --role="roles/bigquery.metadataViewer" --condition=None
> ```
> **Then** the view must be switched on once per project and region (otherwise: *"INFORMATION_SCHEMA.TABLE_STORAGE hasn't been enabled for project …"*). This needs `bigquery.config.update` (Owner or BigQuery Admin), and full data takes about a day to appear:
> ```sql
> ALTER PROJECT `dagster-explore-dev`
> SET OPTIONS (`region-us-central1.enable_info_schema_storage` = TRUE);
> -- confirm: SELECT option_name, option_value FROM `region-us-central1`.INFORMATION_SCHEMA.PROJECT_OPTIONS;
> ```
> Until then, or without either step, a rough alternative is the legacy per-dataset meta-table: `SELECT table_id, row_count, size_bytes FROM nasa_power.__TABLES__` (logical bytes only).

> [!example]- Solution
> ```sql
> -- 1. Tables and their DDL
> SELECT table_name, table_type, ddl
> FROM nasa_power.INFORMATION_SCHEMA.TABLES
> ORDER BY table_name;
> ```
> ```sql
> -- 2. Partitioning and clustering columns
> SELECT table_name, column_name, data_type, is_partitioning_column, clustering_ordinal_position
> FROM nasa_power.INFORMATION_SCHEMA.COLUMNS
> WHERE table_name IN ('met_daily', 'region_daily')
> ORDER BY table_name, ordinal_position;
> ```
> ```sql
> -- 3. Partitions: one per month, written by one Dagster partition each
> SELECT partition_id, total_rows, ROUND(total_logical_bytes / 1e6, 2) AS mb, last_modified_time
> FROM nasa_power.INFORMATION_SCHEMA.PARTITIONS
> WHERE table_name = 'met_daily'
> ORDER BY partition_id DESC
> LIMIT 12;
> ```
> ```sql
> -- 4. Logical vs physical bytes
> SELECT table_name, total_rows,
>   ROUND(total_logical_bytes / 1e6, 1) AS logical_mb,
>   ROUND(total_physical_bytes / 1e6, 1) AS physical_mb
> FROM `region-us-central1`.INFORMATION_SCHEMA.TABLE_STORAGE
> WHERE table_schema = 'nasa_power'
> ORDER BY total_logical_bytes DESC;
> ```
> **What to notice:**
> - `partition_id` looks like `202511`; that is the same key Dagster writes with `met_daily$202511`.
> - Physical bytes are much smaller than logical. A dataset can be billed on either storage model, which is worth knowing for large datasets.

### Ex 2: Partition pruning, clustering, and dry runs
**Concept:** On-demand queries are billed by **bytes read from the columns you touch**:
- a filter on the partitioning column skips whole partitions (*pruning*);
- a filter on clustering columns skips blocks inside them;
- a **dry run** estimates the bytes without running anything (free).

**Task:** dry-run each query and record the estimate (the editor shows "This query will process …" top right). Then run them and read **Job information → Bytes billed**. Fill in the table.

| Query                                          | Dry-run estimate | Bytes billed     |
| ---------------------------------------------- | ---------------- | ---------------- |
| a. 4 columns, whole table                      | 204.75 MB        | 205 MB           |
| b. same, one month (`date` filter)             | 1.03 MB          | 10 MB            |
| c. `SELECT *`, one month                       | 4.1 MB           | 10 MB            |
| d. 4 columns, whole table, `region = 'North'`  |                  | 205 MB           |
| e. query a again with Max bytes billed = 10 MB | 204.75 MB        | (results cached) |

**Hint:**
- In the CLI: `bq query --dry_run --nouse_legacy_sql '…'`.
- For (d), the dry run *cannot* predict cluster pruning, so compare its estimate with what was actually billed.
- Use the table's **Preview** tab (free) rather than `SELECT * … LIMIT 10`.

> [!example]- Solution
> ```sql
> -- a. four columns, every partition
> SELECT date, region, t2m, prectotcorr FROM nasa_power.met_daily;
> ```
> ```sql
> -- b. partition pruning: one month of ~200
> SELECT date, region, t2m, prectotcorr FROM nasa_power.met_daily
> WHERE date BETWEEN '2025-01-01' AND '2025-01-31';
> ```
> ```sql
> -- c. more columns = more bytes, even for the same rows
> SELECT * FROM nasa_power.met_daily
> WHERE date BETWEEN '2025-01-01' AND '2025-01-31';
> ```
> ```sql
> -- d. clustering on region: estimate stays high, bytes billed drop
> SELECT date, region, t2m, prectotcorr FROM nasa_power.met_daily
> WHERE region = 'North';
> ```
> **What to notice:**
> - (b) is roughly 1/200th of (a), but it is still **billed at the 10 MB minimum**.
> - (c) is wider than (b) only because of columns.
> - (d) bills noticeably less than its own estimate.
> - (e) fails with *"Query exceeded limit for bytes billed"* and costs nothing. That one setting is the cheapest insurance in BigQuery.
>
> **Pruning pitfall:** constrain the partitioning column directly. `date BETWEEN …` prunes. Wrapping `date` in a function (`EXTRACT(…)`, `FORMAT_DATE(…)`) can make BigQuery read every partition. Ex 10 shows this on purpose. Confirm with a dry run.

### Ex 3: Audit what Dagster has been doing with `JOBS_BY_PROJECT`
**Concept:** every load, query and CTAS is a **job** with bytes, slot time and a destination. That makes it the best place to see your real BigQuery cost and who caused it.

**Task:**
1. List the last 7 days of jobs: who ran them, job type, statement type, destination table, MB processed and billed, slot seconds.
2. Summarise by `user_email` and `job_type`, with an estimated cost at $6.25 per TiB (ignoring the free tier).

**Hint:** the view is region-qualified. Dagster's identity is the `dagster-run-power@…` service account. The roll-ups appear as `CREATE_TABLE_AS_SELECT`, and the monthly loads as `LOAD` jobs with destination `met_daily`.

> [!example]- Solution
> ```sql
> SELECT creation_time, user_email, job_type, statement_type,
>   destination_table.table_id AS destination,
>   ROUND(total_bytes_processed / 1e6, 1) AS mb_processed,
>   ROUND(total_bytes_billed / 1e6, 1) AS mb_billed,
>   ROUND(total_slot_ms / 1000, 1) AS slot_s
> FROM `region-us-central1`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
> WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
> ORDER BY creation_time DESC
> LIMIT 200;
> ```
> ```sql
> SELECT user_email, job_type, COUNT(*) AS jobs,
>   ROUND(SUM(total_bytes_billed) / POW(1024, 3), 3) AS gib_billed,
>   ROUND(SUM(total_bytes_billed) / POW(1024, 4) * 6.25, 4) AS est_usd_before_free_tier
> FROM `region-us-central1`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
> WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
> GROUP BY user_email, job_type
> ORDER BY gib_billed DESC;
> ```
> **What to notice:**
> - **Load jobs are free**: they show bytes but no billed query bytes. That is why the pipeline loads Parquet rather than streaming or running `INSERT`.
> - The backfill's query jobs mostly sit at the 10 MB minimum.

### Ex 4: External table over the GCS Parquet vs the native table
**Concept:** BigQuery can query files in GCS in place (an **external table**, with hive-style partition columns taken from the path `met_daily/year=2025/month=01/`). Native tables are faster and clusterable, and their results are cached. External tables avoid loading entirely.

**Task:**
1. Create `nasa_power_dev.met_daily_ext` over `gs://dagster-explore-dev-dagster-power-curated/met_daily/`, with `year` and `month` as partition columns and a **required** partition filter.
2. Run the same January-2025 average-temperature-by-region query against the external and native tables. Compare duration and bytes.
3. Try the external query *without* a `year`/`month` filter and read the error.

> [!example]- Solution
> ```sql
> CREATE OR REPLACE EXTERNAL TABLE nasa_power_dev.met_daily_ext
> WITH PARTITION COLUMNS (year INT64, month INT64)
> OPTIONS (
>   format = 'PARQUET',
>   uris = ['gs://dagster-explore-dev-dagster-power-curated/met_daily/*'],
>   hive_partition_uri_prefix = 'gs://dagster-explore-dev-dagster-power-curated/met_daily',
>   require_hive_partition_filter = TRUE
> );
> ```
> ```sql
> SELECT region, ROUND(AVG(t2m), 2) AS t2m_c
> FROM nasa_power_dev.met_daily_ext
> WHERE year = 2025 AND month = 1
> GROUP BY region ORDER BY region;
> ```
> ```sql
> SELECT region, ROUND(AVG(t2m), 2) AS t2m_c
> FROM nasa_power.met_daily
> WHERE date BETWEEN '2025-01-01' AND '2025-01-31'
> GROUP BY region ORDER BY region;
> ```
> **What to notice:**
> - The answers match.
> - The external query reads from GCS every time (no result cache, no clustering).
> - `require_hive_partition_filter` is the external-table version of the max-bytes guardrail.
> - The Parquet stores values as `FLOAT32`; BigQuery reads them as `FLOAT64`.
>
> **When to use which:** external tables suit exploration and data you query rarely; load into native tables for anything you serve.

---

## Part B: Through the years

### Ex 5: Trend lines with statistical aggregates (feeds V1)
**Concept:** BigQuery has `CORR`, `COVAR_SAMP`, `VAR_SAMP` and friends, so a least-squares slope is just `COVAR_SAMP(x, y) / VAR_SAMP(x)`, with no export to Python needed.

**Task:** for each region, compute the temperature trend in **°C per decade** and the rainfall trend in **mm per decade** over complete years, plus the correlation of temperature with year.

> [!example]- Solution
> ```sql
> SELECT region,
>   COUNT(*) AS years,
>   ROUND(10 * COVAR_SAMP(year, t2m_c) / VAR_SAMP(year), 2) AS t2m_c_per_decade,
>   ROUND(10 * COVAR_SAMP(year, t2m_max_c) / VAR_SAMP(year), 2) AS t2m_max_c_per_decade,
>   ROUND(10 * COVAR_SAMP(year, precip_mm) / VAR_SAMP(year), 0) AS precip_mm_per_decade,
>   ROUND(CORR(year, t2m_c), 2) AS r_t2m_vs_year
> FROM nasa_power.region_annual
> WHERE complete
> GROUP BY region
> ORDER BY region;
> ```
> **What to notice:** compare regions, and compare `t2m_max` with `t2m`. With ~16 years and strong year-to-year swings (El Niño years, for example), `r` tells you how much of the variation the straight line actually explains.

**Visualise (V1):** use `region_annual_anomaly` directly. Plot year on the x-axis and `t2m_anomaly_c` on the y-axis, with **one panel per region** sharing the same y-scale and a zero line.

### Ex 6: Window functions: year-over-year change and moving averages (feeds V2)
**Concept:** `OVER (PARTITION BY … ORDER BY …)` computes across neighbouring rows without collapsing them. A **named `WINDOW`** keeps it readable, and you can extend a named window with a frame.

**Task:** for each region and complete year, show annual rainfall, the change from the previous year (`LAG`), and a centred-or-trailing **3-year moving average**.

> [!example]- Solution
> ```sql
> SELECT region, year,
>   ROUND(precip_mm) AS precip_mm,
>   ROUND(precip_mm - LAG(precip_mm) OVER w) AS change_vs_prev_year_mm,
>   ROUND(AVG(precip_mm) OVER (w ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)) AS trailing_3yr_avg_mm,
>   ROUND(AVG(precip_mm) OVER (w ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)) AS centred_3yr_avg_mm
> FROM nasa_power.region_annual
> WHERE complete
> WINDOW w AS (PARTITION BY region ORDER BY year)
> ORDER BY region, year;
> ```
> **What to notice:**
> - The first rows of each region have short windows; the `AVG` is over fewer years, so treat the edges carefully.
> - The centred average shifts the smoothed curve back by a year compared with the trailing one.

**Visualise (V2):** annual rainfall as **bars**, with the 3-year average as a **line** on the same mm axis (same unit, one axis). Use one chart per region, or a region filter.

### Ex 7: Ranking and `PIVOT` into chart-ready wide format (feeds V1/V2)
**Concept:**
- `RANK()` with `QUALIFY` gives top-N per group in one pass.
- `PIVOT` turns long rows (year, region, value) into wide columns (year, India, North, …), which is what many charting tools and spreadsheets want.

**Task:**
1. The three hottest and three wettest years per region, by anomaly.
2. A wide table of temperature anomalies, one row per year and one column per region.

> [!example]- Solution
> ```sql
> -- 1. Top 3 hottest years per region
> SELECT region, year, ROUND(t2m_anomaly_c, 2) AS t2m_anomaly_c,
>   RANK() OVER (PARTITION BY region ORDER BY t2m_anomaly_c DESC) AS hottest_rank
> FROM nasa_power.region_annual_anomaly
> WHERE TRUE  -- some BigQuery versions require WHERE/GROUP BY/HAVING alongside QUALIFY
> QUALIFY hottest_rank <= 3
> ORDER BY region, hottest_rank;
> ```
> Swap in `ORDER BY precip_anomaly_pct DESC` for the wettest, and `ASC` for the driest.
> ```sql
> -- 2. Long -> wide
> SELECT *
> FROM (
>   SELECT year, region, ROUND(t2m_anomaly_c, 2) AS anomaly
>   FROM nasa_power.region_annual_anomaly
> )
> PIVOT (ANY_VALUE(anomaly) FOR region IN ('India', 'North', 'South', 'East', 'West', 'Central'))
> ORDER BY year;
> ```
> **What to notice:** `PIVOT` needs the list of values up front. For a dynamic list you would build the SQL string with `EXECUTE IMMEDIATE`, which is a scripting feature worth trying once.

---

## Part C: Through the months

### Ex 8: The seasonal cycle (climatology) (feeds V3)
**Concept:** grouping by **month of year** (`EXTRACT(MONTH FROM month)`) rather than by month gives the average shape of a year. Use the same set of years for every month, or the climatology is biased.

**Task:** for each region and calendar month, compute mean temperature, mean daily maximum, mean monthly rainfall, and the driest and wettest value of that month, over **2010–2025 complete months only** (so every month has 16 years).

> [!example]- Solution
> ```sql
> SELECT region,
>   EXTRACT(MONTH FROM month) AS month_num,
>   FORMAT_DATE('%b', ANY_VALUE(month)) AS month_name,
>   ROUND(AVG(t2m_c), 1) AS mean_t2m_c,
>   ROUND(AVG(t2m_max_c), 1) AS mean_t2m_max_c,
>   ROUND(AVG(precip_mm)) AS mean_precip_mm,
>   ROUND(MIN(precip_mm)) AS driest_precip_mm,
>   ROUND(MAX(precip_mm)) AS wettest_precip_mm,
>   COUNT(*) AS years
> FROM nasa_power.region_monthly
> WHERE complete AND month < DATE '2026-01-01'
> GROUP BY region, month_num
> ORDER BY region, month_num;
> ```
> **What to notice:**
> - The pre-monsoon heat peak (around May) comes *before* the rainfall peak (July–August).
> - The **South** has a second rainfall bump in October–December from the north-east monsoon, which shows up clearly against the other regions.
> - The min–max spread shows how variable each month is.

**Visualise (V3):**
- **Temperature chart:** x = month (Jan–Dec), one line per region.
- **Rainfall chart:** x = month, bars, with the min–max as an error band if your tool supports it.
- Keep them as **two charts stacked vertically**, never one chart with two y-axes.

### Ex 9: Monthly anomalies and a year × month heatmap (feeds V4)
**Concept:** a fair monthly anomaly compares each month with **its own calendar month's** baseline, so a hot May isn't measured against January. This also shows the **CTAS** pattern: persist a result as a table so charts read it cheaply.

**Task:**
1. Build `nasa_power_dev.region_monthly_anomaly`: for each region and month, the temperature anomaly (°C) and the rainfall anomaly (%) against that calendar month's 2010–2020 mean.
2. From it, make India's heatmap matrix: one row per year, 12 columns `Jan`…`Dec`.

> [!example]- Solution
> ```sql
> CREATE OR REPLACE TABLE nasa_power_dev.region_monthly_anomaly
> CLUSTER BY region AS
> WITH m AS (
>   SELECT region, month,
>     EXTRACT(YEAR FROM month) AS year,
>     EXTRACT(MONTH FROM month) AS mon,
>     t2m_c, t2m_max_c, precip_mm
>   FROM nasa_power.region_monthly
>   WHERE complete
> ),
> clim AS (
>   SELECT region, mon,
>     AVG(t2m_c) AS base_t2m_c,
>     AVG(t2m_max_c) AS base_t2m_max_c,
>     AVG(precip_mm) AS base_precip_mm
>   FROM m
>   WHERE year BETWEEN 2010 AND 2020
>   GROUP BY region, mon
> )
> SELECT m.region, m.month, m.year, m.mon,
>   m.t2m_c, m.t2m_c - c.base_t2m_c AS t2m_anomaly_c,
>   m.t2m_max_c - c.base_t2m_max_c AS t2m_max_anomaly_c,
>   m.precip_mm, SAFE_DIVIDE(m.precip_mm, c.base_precip_mm) - 1 AS precip_anomaly_pct
> FROM m
> JOIN clim AS c USING (region, mon);
> ```
> ```sql
> SELECT *
> FROM (
>   SELECT year, FORMAT_DATE('%b', month) AS mon_name, ROUND(t2m_anomaly_c, 2) AS anomaly
>   FROM nasa_power_dev.region_monthly_anomaly
>   WHERE region = 'India'
> )
> PIVOT (ANY_VALUE(anomaly) FOR mon_name IN
>   ('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'))
> ORDER BY year;
> ```
> **What to notice:**
> - Rainfall anomalies in % explode in dry months: a 10 mm January against a 5 mm normal is +100%. For the heatmap, consider rainfall anomaly in **mm** (`precip_mm - base_precip_mm`), or show only June–September.
> - The 2010–2020 rows average close to zero by construction.

**Visualise (V4):**
- Heatmap with rows = year and columns = month.
- **Diverging** colour scale: blue (cooler) → neutral grey at 0 → red (warmer), symmetric around 0 (`vmin = -vmax`).
- Use a separate heatmap for rainfall, with brown (drier) → grey → blue/green (wetter).

### Ex 10: The monsoon season (feeds V5)
**Concept:** a **running total** (`SUM … OVER (PARTITION BY year ORDER BY date)`) gives the classic monsoon-progress curve. This also shows a **join** between two roll-ups.

**Task:**
1. For India, the cumulative June–September rainfall per day of season, for every year (one line per year).
2. For each region, the **share of annual rainfall** that falls in June–September.
3. *Pruning check:* dry-run (1) with the month filter written as `EXTRACT(MONTH FROM date) BETWEEN 6 AND 9`, then with `date BETWEEN '2025-06-01' AND '2025-09-30'`. Does the estimate change? Why?

> [!example]- Solution
> ```sql
> -- 1. Monsoon progress curves
> SELECT EXTRACT(YEAR FROM date) AS year, date,
>   DATE_DIFF(date, DATE(EXTRACT(YEAR FROM date), 6, 1), DAY) + 1 AS day_of_season,
>   ROUND(SUM(precip_mm_day) OVER (PARTITION BY EXTRACT(YEAR FROM date) ORDER BY date), 1) AS cumulative_mm
> FROM nasa_power.region_daily
> WHERE region = 'India' AND EXTRACT(MONTH FROM date) BETWEEN 6 AND 9
> ORDER BY year, date;
> ```
> ```sql
> -- 2. How much of the year's rain is monsoon rain?
> SELECT m.region, m.year,
>   ROUND(m.jjas_precip_mm) AS jjas_mm,
>   ROUND(a.precip_mm) AS annual_mm,
>   ROUND(100 * m.jjas_precip_mm / a.precip_mm, 1) AS jjas_share_pct
> FROM nasa_power.region_monsoon AS m
> JOIN nasa_power.region_annual AS a USING (region, year)
> WHERE m.complete AND a.complete
> ORDER BY m.region, m.year;
> ```
> **What to notice:**
> - India's June–September total can be sanity-checked against IMD's long-period average of about **87 cm** (1971–2020). Expect the same ballpark, not an exact match: this is a reanalysis averaged over ~55 km cells, not a rain-gauge network.
> - The South's monsoon share is clearly lower because of October–December rain.
> - **Pruning:** `EXTRACT(MONTH …)` cuts across every year, so all partitions are still read. Only a contiguous `date` range lets BigQuery skip partitions. Here `region_daily` is tiny either way, so it bills the 10 MB minimum regardless.

**Visualise (V5):**
- x = `day_of_season` (1–122), y = `cumulative_mm`, one thin line per year.
- Highlight the current or selected year in a strong colour and draw the rest in light grey, plus the 2010–2020 mean curve. This works better than 16 coloured lines.

---

## Part D: Extremes from the cell-level table

### Ex 11: Hot days and heavy-rain days per year
**Concept:** this is the one exercise that needs the big `met_daily` table, so use **pruning + clustering + only the needed columns**. `COUNTIF` keeps conditional counts compact.

**Task:** per region and year (2010–2025), the average number of days per grid cell with:
- daily maximum ≥ 45 °C;
- rainfall ≥ 64.5 mm (IMD "heavy");
- rainfall ≥ 115.6 mm (IMD "very heavy").

Normalise by cell count so big and small regions compare fairly. Before running, dry-run it and note the bytes.

> [!example]- Solution
> ```sql
> SELECT region, EXTRACT(YEAR FROM date) AS year,
>   ROUND(COUNTIF(t2m_max >= 45) / COUNT(DISTINCT cell_id), 2) AS days_ge_45c_per_cell,
>   ROUND(COUNTIF(prectotcorr >= 64.5) / COUNT(DISTINCT cell_id), 2) AS heavy_rain_days_per_cell,
>   ROUND(COUNTIF(prectotcorr >= 115.6) / COUNT(DISTINCT cell_id), 2) AS very_heavy_rain_days_per_cell
> FROM nasa_power.met_daily
> WHERE date BETWEEN '2010-01-01' AND '2025-12-31'
> GROUP BY region, year
> ORDER BY region, year;
> ```
> **What to notice:**
> - Cell means smooth out local extremes, so counts are far lower than station-based reports. The *trend* across years is the useful part.
> - Re-run with `AND region = 'North'` and compare bytes billed (clustering at work).
> - Persist this as `nasa_power_dev.region_extremes_annual` with `CREATE OR REPLACE TABLE … AS` if you want to chart it.

---

## Part E: Maps (BigQuery GIS)

### Ex 12: Where is it warming? Change per grid cell (feeds V6)
**Concept:** `GEOGRAPHY` columns plus conditional aggregation give a "then vs now" map in one query. `ST_INTERSECTION` with the India outline clips cells at the border so the map looks right.

**Task:**
1. For each cell, the change in mean temperature and the % change in annual rainfall between **2010–2014** and **2021–2025**, with its geometry.
2. Clip each cell to India's outline, built with `ST_UNION_AGG` over `nasa_power.states`.

> [!example]- Solution
> ```sql
> WITH change AS (
>   SELECT cell_id,
>     ANY_VALUE(state) AS state,
>     ANY_VALUE(region) AS region,
>     AVG(IF(year BETWEEN 2021 AND 2025, t2m_c, NULL))
>       - AVG(IF(year BETWEEN 2010 AND 2014, t2m_c, NULL)) AS t2m_change_c,
>     SAFE_DIVIDE(AVG(IF(year BETWEEN 2021 AND 2025, precip_mm, NULL)),
>                 AVG(IF(year BETWEEN 2010 AND 2014, precip_mm, NULL))) - 1 AS precip_change_pct,
>     ANY_VALUE(cell_geog) AS cell_geog
>   FROM nasa_power.cell_annual
>   GROUP BY cell_id
> ),
> india AS (
>   SELECT ST_UNION_AGG(geog) AS geog FROM nasa_power.states
> )
> SELECT c.cell_id, c.state, c.region,
>   ROUND(c.t2m_change_c, 2) AS t2m_change_c,
>   ROUND(c.precip_change_pct, 3) AS precip_change_pct,
>   ST_INTERSECTION(c.cell_geog, india.geog) AS geog
> FROM change AS c
> CROSS JOIN india;
> ```
> **What to notice:**
> - `GEOGRAPHY` can't be grouped or ordered by; carry it through with `ANY_VALUE`.
> - `ST_UNION_AGG` over 36 detailed polygons is the slow part. If you'll use the outline often, persist it once with `CREATE TABLE nasa_power_dev.india_outline AS …`.

**Visualise (V6a):**
- In BigQuery Studio, the query results show a **Visualization** tab when a `GEOGRAPHY` column is present (if your console doesn't show it, use BigQuery Geo Viz).
- Style by `t2m_change_c` with a **diverging** scale centred on 0.

### Ex 13: State averages for a choropleth (feeds V6)
**Concept:** this is an **area-weighted** aggregation (the same `india_m2` weights the pipeline uses for regions), then a join back to the state polygons. You must aggregate *before* joining, because GEOGRAPHY can't be grouped by.

**Task:** mean annual rainfall and mean temperature per state over 2010–2025, area-weighted, with the state polygon.

> [!example]- Solution
> ```sql
> WITH state_year AS (
>   SELECT c.state, c.year,
>     SUM(c.precip_mm * g.india_m2) / SUM(g.india_m2) AS precip_mm,
>     SUM(c.t2m_c * g.india_m2) / SUM(g.india_m2) AS t2m_c
>   FROM nasa_power.cell_annual AS c
>   JOIN nasa_power.grid_cells AS g USING (cell_id)
>   WHERE c.year BETWEEN 2010 AND 2025
>   GROUP BY c.state, c.year
> ),
> state_mean AS (
>   SELECT state, AVG(precip_mm) AS mean_annual_precip_mm, AVG(t2m_c) AS mean_t2m_c
>   FROM state_year
>   GROUP BY state
> )
> SELECT s.state, s.region,
>   ROUND(m.mean_annual_precip_mm) AS mean_annual_precip_mm,
>   ROUND(m.mean_t2m_c, 1) AS mean_t2m_c,
>   s.geog
> FROM state_mean AS m
> JOIN nasa_power.states AS s USING (state)
> ORDER BY mean_annual_precip_mm DESC;
> ```
> **What to notice:**
> - Very small UTs (Chandigarh, Delhi, Puducherry, Lakshadweep) may be missing: each cell goes to the state it overlaps *most*, so a tiny UT may never win a cell.
> - Meghalaya and the Western Ghats states should top the rainfall list.

**Visualise (V6b):** a choropleth of states, using a **sequential single-hue** scale (light → dark blue) for rainfall and a separate map for temperature.

---

## Part F: Serving the charts, and a taste of BigQuery ML

### Ex 14: Table vs view vs materialized view
**Concept:** three ways to serve the same aggregate:
- a **view** re-runs its SQL on every read;
- a **table** (CTAS, what the pipeline does) is a snapshot you rebuild;
- a **materialized view** is refreshed by BigQuery itself, incrementally where possible, and can answer queries against the base table automatically.

**Task:** create all three over `region_daily` for monthly rainfall per region, in `nasa_power_dev`. Query each, compare bytes, then check the MV's refresh state. After tomorrow's 07:30 IST Dagster refresh rewrites a `region_daily` partition, check it again.

> [!example]- Solution
> ```sql
> CREATE OR REPLACE VIEW nasa_power_dev.v_monthly_precip AS
> SELECT DATE_TRUNC(date, MONTH) AS month, region, SUM(precip_mm_day) AS precip_mm, COUNT(*) AS days
> FROM nasa_power.region_daily
> GROUP BY month, region;
> ```
> ```sql
> CREATE OR REPLACE TABLE nasa_power_dev.t_monthly_precip AS
> SELECT DATE_TRUNC(date, MONTH) AS month, region, SUM(precip_mm_day) AS precip_mm, COUNT(*) AS days
> FROM nasa_power.region_daily
> GROUP BY month, region;
> ```
> ```sql
> CREATE MATERIALIZED VIEW nasa_power_dev.mv_monthly_precip AS
> SELECT DATE_TRUNC(date, MONTH) AS month, region, SUM(precip_mm_day) AS precip_mm, COUNT(*) AS days
> FROM nasa_power.region_daily
> GROUP BY month, region;
> ```
> ```sql
> SELECT table_name, last_refresh_time, refresh_watermark, last_refresh_status
> FROM nasa_power_dev.INFORMATION_SCHEMA.MATERIALIZED_VIEWS;
> ```
> **What to notice:**
> - An MV can't be `CREATE OR REPLACE`d and its SQL can't be edited afterwards. Drop it and recreate it instead.
> - MVs support only a subset of SQL: no window functions, for example, so Ex 6 and Ex 9 couldn't be MVs.
> - Dagster *overwrites* `region_daily` partitions; BigQuery then refreshes the affected part of the MV.
> - This is why the pipeline uses CTAS tables: tiny, explicit, versioned with the code, and visible as Dagster assets. Drop the MV after the exercise (`DROP MATERIALIZED VIEW nasa_power_dev.mv_monthly_precip`), because it would otherwise keep refreshing.

### Ex 15 (bonus): Separate trend from season with BigQuery ML
**Concept:** an `ARIMA_PLUS` time-series model decomposes a monthly series into **trend + yearly seasonality + residual**. That gives "through the years" and "through the months" in one model, trained and queried in SQL.

**Task:** train one model per region on monthly mean temperature, then pull India's decomposition and a 12-month forecast.

> [!example]- Solution
> ```sql
> CREATE OR REPLACE MODEL nasa_power_dev.t2m_arima
> OPTIONS (
>   model_type = 'ARIMA_PLUS',
>   time_series_timestamp_col = 'month',
>   time_series_data_col = 't2m_c',
>   time_series_id_col = 'region',
>   data_frequency = 'MONTHLY'
> ) AS
> SELECT month, region, t2m_c
> FROM nasa_power.region_monthly
> WHERE complete;
> ```
> ```sql
> SELECT region, time_series_timestamp, time_series_type,
>   ROUND(time_series_data, 2) AS t2m_c,
>   ROUND(trend, 2) AS trend_c,
>   ROUND(seasonal_period_yearly, 2) AS seasonal_c
> FROM ML.EXPLAIN_FORECAST(MODEL nasa_power_dev.t2m_arima,
>                          STRUCT(12 AS horizon, 0.9 AS confidence_level))
> WHERE region = 'India'
> ORDER BY time_series_timestamp;
> ```
> **What to notice:**
> - Plot `trend_c` alone: it is the "through the years" line with the seasons removed.
> - `seasonal_c` is the "through the months" shape.
> - Repeat with `time_series_data_col = 'precip_mm'`; rainfall is far noisier, and the decomposition shows it.
> - Check the job's bytes billed: tiny input, negligible cost.

---

## 7. Visualise it

### 7.1 Data Studio (formerly Looker Studio) dashboard (free; queries bill to the project)

> [!tip] Built version
> The full build, using **custom queries** instead of `nasa_power_dev` tables (so nothing expires), is in [[08 - Data Studio Dashboard (BigQuery Custom Queries)|note 08]].
1. Go to `datastudio.google.com` → **Create → Report → Add data → BigQuery** → project `dagster-explore-dev`. Pick tables rather than custom queries, so charts read small persisted tables.
2. Build four pages:

| Page | Charts | Source |
|---|---|---|
| Through the years | V1 time series (dimension `year` set to type *Year*, breakdown `region`, metric `t2m_anomaly_c`); V2 bars of `precip_mm` | `region_annual_anomaly`, `region_annual` |
| Through the months | V3 two line/bar charts by month; V4 **pivot table with heatmap** (rows `year`, columns `mon`, metric `t2m_anomaly_c`) | Ex 8 result persisted as a table, `nasa_power_dev.region_monthly_anomaly` |
| Monsoon | V5 line chart (x `day_of_season`, breakdown `year`), with a year filter control | Ex 10 result persisted as a table |
| Maps | V6 **Google Maps → filled area**, using the `GEOGRAPHY` column | Ex 12 / Ex 13 results persisted as tables |

3. Add one **region dropdown control** at the top of each page, so filters live in one row above the charts.

**Caveat:** `nasa_power_dev` tables expire after 7 days, so a dashboard on them breaks after a week. Once the queries are settled, promote them into the pipeline (§8) and repoint the data sources to `nasa_power`.

### 7.2 Python notebook (Colab Enterprise in BigQuery Studio, or any Python with `gcloud auth application-default login`)
Colab Enterprise bills for its runtime VM while it runs: stop the runtime when you're done. To run locally instead: `pip install google-cloud-bigquery db-dtypes pandas matplotlib`.

```python
from google.cloud import bigquery
import matplotlib.pyplot as plt

client = bigquery.Client(project="dagster-explore-dev", location="us-central1")
REGIONS = ["India", "North", "Central", "West", "East", "South"]

# V1 + V2: annual anomalies as small multiples, one y-scale per measure (no dual axes)
annual = client.query("""
    SELECT year, region, t2m_anomaly_c, precip_anomaly_pct
    FROM nasa_power.region_annual_anomaly
    ORDER BY year
""").to_dataframe()

fig, axes = plt.subplots(2, len(REGIONS), figsize=(18, 5.5), sharex=True, sharey="row")
for i, region in enumerate(REGIONS):
    d = annual[annual.region == region]
    axes[0, i].plot(d.year, d.t2m_anomaly_c, color="#c2410c", lw=2, marker="o", ms=4)
    axes[1, i].bar(d.year, 100 * d.precip_anomaly_pct,
                   color=["#2563eb" if v >= 0 else "#a16207" for v in d.precip_anomaly_pct])
    axes[0, i].set_title(region)
    for ax in axes[:, i]:
        ax.axhline(0, color="#9ca3af", lw=1)
        ax.grid(axis="y", color="#e5e7eb", lw=0.8)
        ax.spines[["top", "right"]].set_visible(False)
axes[0, 0].set_ylabel("Temperature anomaly (°C)")
axes[1, 0].set_ylabel("Rainfall anomaly (%)")
fig.suptitle("Annual anomalies vs the 2010–2020 baseline")
fig.tight_layout()

# V4: India year x month temperature-anomaly heatmap (needs Ex 9's table)
monthly = client.query("""
    SELECT year, mon, t2m_anomaly_c
    FROM nasa_power_dev.region_monthly_anomaly
    WHERE region = 'India'
""").to_dataframe()
grid = monthly.pivot(index="year", columns="mon", values="t2m_anomaly_c").sort_index()
lim = grid.abs().max().max()

fig, ax = plt.subplots(figsize=(8, 6))
im = ax.imshow(grid, cmap="RdBu_r", vmin=-lim, vmax=lim, aspect="auto")  # diverging, centred on 0
ax.set_xticks(range(12), list("JFMAMJJASOND"))
ax.set_yticks(range(len(grid.index)), grid.index)
fig.colorbar(im, label="°C vs same-month 2010–2020 mean")
ax.set_title("India: monthly temperature anomaly")
plt.show()
```

### 7.3 Chart rules for this data
- **Never a dual-axis chart** for temperature and rainfall. Use two charts stacked with a shared x-axis, or small multiples.
- **Colour by job:**
  - anomalies → **diverging** (two hues, neutral grey at 0, symmetric limits);
  - rainfall amounts → **sequential** single hue (light → dark);
  - regions → a **fixed** colour per region that never changes between charts or filters (or, better, small multiples with no colour needed).
- Six regions in one line chart is the limit. With India as the headline, show it bold and the regions in light grey, or facet.
- Label the baseline ("vs 2010–2020") on every anomaly chart, and mark 2026 as partial if it appears.

## 8. Promote what you keep into the pipeline
Exercises that produce a table you want permanently (good candidates: `region_monthly_anomaly` from Ex 9, the monsoon curves from Ex 10, `region_extremes_annual` from Ex 11, the map tables from Ex 12–13) become new entries in `app/power_pipeline/sql.py` `ROLLUPS`:
- they get built by `power_rollups_job`;
- they refresh automatically through `power_rollups_automation`;
- they live in `nasa_power` with no expiry, which is the right home for a Looker Studio dashboard.

## Progress
- [ ] Ex 1 `INFORMATION_SCHEMA`
- [ ] Ex 2 pruning, clustering, dry runs (table filled in)
- [ ] Ex 3 `JOBS_BY_PROJECT` audit
- [ ] Ex 4 external vs native
- [ ] Ex 5 trend slopes → V1
- [ ] Ex 6 window functions → V2
- [ ] Ex 7 ranking and `PIVOT`
- [ ] Ex 8 seasonal cycle → V3
- [ ] Ex 9 monthly anomalies + heatmap → V4
- [ ] Ex 10 monsoon curves → V5
- [ ] Ex 11 extremes
- [ ] Ex 12 cell change map → V6a
- [ ] Ex 13 state choropleth → V6b
- [ ] Ex 14 table vs view vs MV
- [ ] Ex 15 BigQuery ML decomposition
- [ ] Looker Studio dashboard (§7.1)
- [ ] Promote kept tables into the pipeline (§8)

Data: NASA POWER (CC BY 4.0) via the Registry of Open Data on AWS. Boundaries: geoBoundaries.
