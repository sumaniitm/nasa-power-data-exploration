"""BigQuery SQL. `ds` is a fully qualified, backtick-quoted dataset: `project.dataset`."""

from __future__ import annotations


def states_ctas(ds: str) -> str:
    return f"""
CREATE OR REPLACE TABLE {ds}.states
OPTIONS (description = "India ADM1 (states/UTs) from geoBoundaries gbOpen, with region") AS
SELECT
  state,
  state_key,
  state_iso,
  region,
  ST_GEOGFROMGEOJSON(geojson, make_valid => TRUE) AS geog
FROM {ds}.states_raw
"""


def grid_cells_ctas(ds: str) -> str:
    # Cells are lon/lat rectangles: planar => TRUE keeps their edges straight in
    # lon/lat (geodesic edges would bow between corners at the same latitude).
    # Each cell goes to the state it overlaps most; india_m2 (cell ∩ India area)
    # is the weight for area-weighted regional means.
    return f"""
CREATE OR REPLACE TABLE {ds}.grid_cells
CLUSTER BY region, state
OPTIONS (description = "MERRA-2/GEOS-IT 0.5x0.625 deg cells overlapping India; state = largest overlap") AS
WITH cells AS (
  SELECT cell_id, lat, lon, ST_GEOGFROMTEXT(wkt, planar => TRUE) AS cell_geog
  FROM {ds}.grid_cells_raw
),
overlaps AS (
  SELECT
    c.cell_id, c.lat, c.lon, c.cell_geog,
    s.state, s.region,
    ST_AREA(ST_INTERSECTION(c.cell_geog, s.geog)) AS overlap_m2
  FROM cells AS c
  JOIN {ds}.states AS s
    ON ST_INTERSECTS(c.cell_geog, s.geog)
)
SELECT
  cell_id, lat, lon, state, region, cell_geog,
  ST_AREA(cell_geog) AS cell_m2,
  SUM(overlap_m2) OVER (PARTITION BY cell_id) AS india_m2,
  SAFE_DIVIDE(SUM(overlap_m2) OVER (PARTITION BY cell_id), ST_AREA(cell_geog)) AS india_fraction
FROM overlaps
WHERE overlap_m2 > 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY cell_id ORDER BY overlap_m2 DESC, state) = 1
"""


def _wmean(col: str, alias: str) -> str:
    return f"SAFE_DIVIDE(SUM({col} * w), SUM(IF({col} IS NULL, 0, w))) AS {alias}"


# --------------------------------------------------------------------------- #
# region_daily: monthly-partitioned table, rebuilt one partition at a time     #
# --------------------------------------------------------------------------- #
def region_daily_create(ds: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {ds}.region_daily (
  date DATE OPTIONS (description = "Day (local solar time)"),
  region STRING OPTIONS (description = "North/South/East/West/Central, or India for the whole country"),
  t2m_c FLOAT64, t2m_max_c FLOAT64, t2m_min_c FLOAT64, t2m_range_c FLOAT64,
  t2mdew_c FLOAT64, t2mwet_c FLOAT64, ts_c FLOAT64,
  precip_mm_day FLOAT64 OPTIONS (description = "Area-weighted mean precipitation"),
  cells INT64,
  includes_geosit BOOL OPTIONS (description = "Any cell-day from GEOS-IT (preliminary; MERRA-2 replaces it later)")
)
PARTITION BY DATE_TRUNC(date, MONTH)
CLUSTER BY region
OPTIONS (description = "Area-weighted daily means per region, plus region = 'India'")
"""


def region_daily_select(ds: str) -> str:
    """Rows for one month; @month_start / @month_end are query parameters."""
    return f"""
WITH joined AS (
  SELECT m.date, g.region, g.india_m2 AS w, m.source,
         m.t2m, m.t2m_max, m.t2m_min, m.t2m_range, m.t2mdew, m.t2mwet, m.ts, m.prectotcorr
  FROM {ds}.met_daily AS m
  JOIN {ds}.grid_cells AS g USING (cell_id)
  WHERE m.date BETWEEN @month_start AND @month_end
),
expanded AS (
  SELECT * FROM joined
  UNION ALL
  SELECT * REPLACE ('India' AS region) FROM joined
)
SELECT
  date,
  region,
  {_wmean('t2m', 't2m_c')},
  {_wmean('t2m_max', 't2m_max_c')},
  {_wmean('t2m_min', 't2m_min_c')},
  {_wmean('t2m_range', 't2m_range_c')},
  {_wmean('t2mdew', 't2mdew_c')},
  {_wmean('t2mwet', 't2mwet_c')},
  {_wmean('ts', 'ts_c')},
  {_wmean('prectotcorr', 'precip_mm_day')},
  COUNT(*) AS cells,
  LOGICAL_OR(source = 'geosit') AS includes_geosit
FROM expanded
GROUP BY date, region
"""


# --------------------------------------------------------------------------- #
# States: every cell-state overlap as a weight, then state_daily (partitioned) #
# --------------------------------------------------------------------------- #
def cell_state_weights_ctas(ds: str) -> str:
    # grid_cells assigns each ~55 km cell to the ONE state it overlaps most: fine for
    # regions, but small states/UTs (Delhi, Goa, Puducherry, Lakshadweep, ...) would get
    # few or no cells. Here every overlap is kept, and overlap_m2 is the weight, so a
    # state's value is the mean of the cells covering it, weighted by how much of each
    # cell lies inside the state. area_key is the app's id (state_key, spaces -> hyphens).
    return f"""
CREATE OR REPLACE TABLE {ds}.cell_state_weights
CLUSTER BY area_key
OPTIONS (description = "Every grid cell x state overlap (m2): weights for area-weighted state means") AS
WITH cells AS (
  SELECT cell_id, ST_GEOGFROMTEXT(wkt, planar => TRUE) AS cell_geog
  FROM {ds}.grid_cells_raw
),
overlaps AS (
  SELECT
    c.cell_id,
    s.state,
    REPLACE(s.state_key, ' ', '-') AS area_key,
    s.region,
    ST_AREA(ST_INTERSECTION(c.cell_geog, s.geog)) AS overlap_m2
  FROM cells AS c
  JOIN {ds}.states AS s
    ON ST_INTERSECTS(c.cell_geog, s.geog)
)
SELECT cell_id, state, area_key, region, overlap_m2
FROM overlaps
WHERE overlap_m2 > 0
"""


def cell_state_weights_quality(ds: str) -> str:
    return f"""
WITH per_state AS (
  SELECT REPLACE(s.state_key, ' ', '-') AS area_key, s.state, COUNT(w.cell_id) AS cells,
         SUM(w.overlap_m2) / 1e6 AS covered_km2
  FROM {ds}.states AS s
  LEFT JOIN {ds}.cell_state_weights AS w
    ON w.area_key = REPLACE(s.state_key, ' ', '-')
  GROUP BY area_key, s.state
)
SELECT
  COUNT(*) AS states,
  COUNTIF(cells = 0) AS states_without_cells,
  MIN(cells) AS min_cells,
  ARRAY_AGG(STRUCT(state, cells, ROUND(covered_km2, 1) AS covered_km2) ORDER BY cells, state LIMIT 6) AS fewest_cells
FROM per_state
"""


def state_daily_create(ds: str) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {ds}.state_daily (
  date DATE OPTIONS (description = "Day (local solar time)"),
  area_key STRING OPTIONS (description = "App id: state_key with spaces as hyphens"),
  state STRING,
  region STRING,
  t2m_c FLOAT64, t2m_max_c FLOAT64, t2m_min_c FLOAT64, t2m_range_c FLOAT64,
  t2mdew_c FLOAT64, t2mwet_c FLOAT64, ts_c FLOAT64,
  precip_mm_day FLOAT64 OPTIONS (description = "Area-weighted mean precipitation"),
  cells INT64 OPTIONS (description = "Grid cells overlapping the state (small UTs: very few, so a coarse estimate)"),
  includes_geosit BOOL OPTIONS (description = "Any cell-day from GEOS-IT (preliminary; MERRA-2 replaces it later)")
)
PARTITION BY DATE_TRUNC(date, MONTH)
CLUSTER BY region, area_key
OPTIONS (description = "Area-weighted daily means per state/UT, weighted by cell-state overlap")
"""


def state_daily_select(ds: str) -> str:
    """Rows for one month; @month_start / @month_end are query parameters."""
    return f"""
WITH joined AS (
  SELECT m.date, w.area_key, w.state, w.region, w.overlap_m2 AS w, m.source,
         m.t2m, m.t2m_max, m.t2m_min, m.t2m_range, m.t2mdew, m.t2mwet, m.ts, m.prectotcorr
  FROM {ds}.met_daily AS m
  JOIN {ds}.cell_state_weights AS w
    ON w.cell_id = m.cell_id
  WHERE m.date BETWEEN @month_start AND @month_end
)
SELECT
  date,
  area_key,
  ANY_VALUE(state) AS state,
  ANY_VALUE(region) AS region,
  {_wmean('t2m', 't2m_c')},
  {_wmean('t2m_max', 't2m_max_c')},
  {_wmean('t2m_min', 't2m_min_c')},
  {_wmean('t2m_range', 't2m_range_c')},
  {_wmean('t2mdew', 't2mdew_c')},
  {_wmean('t2mwet', 't2mwet_c')},
  {_wmean('ts', 'ts_c')},
  {_wmean('prectotcorr', 'precip_mm_day')},
  COUNT(*) AS cells,
  LOGICAL_OR(source = 'geosit') AS includes_geosit
FROM joined
GROUP BY date, area_key
"""


# --------------------------------------------------------------------------- #
# Roll-up tables (small; fully rebuilt with CREATE OR REPLACE TABLE)           #
# --------------------------------------------------------------------------- #
def region_monthly_ctas(ds: str) -> str:
    # `month` is computed in a CTE so that LAST_DAY(month) is an expression of a
    # grouped column (BigQuery rejects LAST_DAY(DATE_TRUNC(date, MONTH)) when
    # grouping by the alias).
    return f"""
CREATE OR REPLACE TABLE {ds}.region_monthly
CLUSTER BY region
OPTIONS (description = "Monthly per region: mean temperatures, extremes of the regional daily means, total precipitation") AS
WITH daily AS (
  SELECT DATE_TRUNC(date, MONTH) AS month, *
  FROM {ds}.region_daily
)
SELECT
  month,
  region,
  AVG(t2m_c) AS t2m_c,
  AVG(t2m_max_c) AS t2m_max_c,
  AVG(t2m_min_c) AS t2m_min_c,
  MAX(t2m_max_c) AS hottest_day_t2m_max_c,
  MIN(t2m_min_c) AS coldest_day_t2m_min_c,
  AVG(t2mwet_c) AS t2mwet_c,
  SUM(precip_mm_day) AS precip_mm,
  COUNT(*) AS days,
  EXTRACT(DAY FROM LAST_DAY(month)) AS days_in_month,
  COUNT(*) = EXTRACT(DAY FROM LAST_DAY(month)) AS complete,
  LOGICAL_OR(includes_geosit) AS includes_geosit
FROM daily
GROUP BY month, region
"""


def state_monthly_ctas(ds: str) -> str:
    # Same columns as region_monthly, per state/UT, plus `cells` (how many grid cells
    # the estimate rests on: the app flags small UTs as coarse).
    return f"""
CREATE OR REPLACE TABLE {ds}.state_monthly
CLUSTER BY region, area_key
OPTIONS (description = "Monthly per state/UT: mean temperatures, extremes of the state daily means, total precipitation") AS
WITH daily AS (
  SELECT DATE_TRUNC(date, MONTH) AS month, *
  FROM {ds}.state_daily
)
SELECT
  month,
  area_key,
  ANY_VALUE(state) AS state,
  ANY_VALUE(region) AS region,
  AVG(t2m_c) AS t2m_c,
  AVG(t2m_max_c) AS t2m_max_c,
  AVG(t2m_min_c) AS t2m_min_c,
  MAX(t2m_max_c) AS hottest_day_t2m_max_c,
  MIN(t2m_min_c) AS coldest_day_t2m_min_c,
  AVG(t2mwet_c) AS t2mwet_c,
  SUM(precip_mm_day) AS precip_mm,
  COUNT(*) AS days,
  EXTRACT(DAY FROM LAST_DAY(month)) AS days_in_month,
  COUNT(*) = EXTRACT(DAY FROM LAST_DAY(month)) AS complete,
  LOGICAL_OR(includes_geosit) AS includes_geosit,
  MAX(cells) AS cells
FROM daily
GROUP BY month, area_key
"""


def region_annual_ctas(ds: str) -> str:
    return f"""
CREATE OR REPLACE TABLE {ds}.region_annual
CLUSTER BY region
OPTIONS (description = "Calendar year per region: mean temperatures and total precipitation") AS
SELECT
  EXTRACT(YEAR FROM date) AS year,
  region,
  AVG(t2m_c) AS t2m_c,
  AVG(t2m_max_c) AS t2m_max_c,
  AVG(t2m_min_c) AS t2m_min_c,
  MAX(t2m_max_c) AS hottest_day_t2m_max_c,
  AVG(t2mwet_c) AS t2mwet_c,
  SUM(precip_mm_day) AS precip_mm,
  COUNT(*) AS days,
  COUNT(*) >= 365 AS complete
FROM {ds}.region_daily
GROUP BY year, region
"""


def region_monsoon_ctas(ds: str) -> str:
    return f"""
CREATE OR REPLACE TABLE {ds}.region_monsoon
CLUSTER BY region
OPTIONS (description = "South-west monsoon season (June-September) per region and year") AS
SELECT
  EXTRACT(YEAR FROM date) AS year,
  region,
  SUM(precip_mm_day) AS jjas_precip_mm,
  AVG(t2m_c) AS jjas_t2m_c,
  COUNT(*) AS days,
  COUNT(*) = 122 AS complete
FROM {ds}.region_daily
WHERE EXTRACT(MONTH FROM date) BETWEEN 6 AND 9
GROUP BY year, region
"""


def region_annual_anomaly_ctas(ds: str) -> str:
    return f"""
CREATE OR REPLACE TABLE {ds}.region_annual_anomaly
CLUSTER BY region
OPTIONS (description = "Complete years vs the 2010-2020 per-region baseline") AS
WITH annual AS (
  SELECT * FROM {ds}.region_annual WHERE complete
),
baseline AS (
  SELECT region,
         AVG(t2m_c) AS base_t2m_c,
         AVG(t2m_max_c) AS base_t2m_max_c,
         AVG(t2m_min_c) AS base_t2m_min_c,
         AVG(precip_mm) AS base_precip_mm
  FROM annual
  WHERE year BETWEEN 2010 AND 2020
  GROUP BY region
)
SELECT
  a.year,
  a.region,
  a.t2m_c, a.t2m_c - b.base_t2m_c AS t2m_anomaly_c,
  a.t2m_max_c - b.base_t2m_max_c AS t2m_max_anomaly_c,
  a.t2m_min_c - b.base_t2m_min_c AS t2m_min_anomaly_c,
  a.precip_mm, a.precip_mm - b.base_precip_mm AS precip_anomaly_mm,
  SAFE_DIVIDE(a.precip_mm, b.base_precip_mm) - 1 AS precip_anomaly_pct
FROM annual AS a
JOIN baseline AS b USING (region)
"""


def cell_annual_ctas(ds: str) -> str:
    return f"""
CREATE OR REPLACE TABLE {ds}.cell_annual
CLUSTER BY region, state
OPTIONS (description = "Per grid cell and year, with geometry for maps") AS
SELECT
  EXTRACT(YEAR FROM m.date) AS year,
  m.cell_id,
  ANY_VALUE(g.lat) AS lat,
  ANY_VALUE(g.lon) AS lon,
  ANY_VALUE(g.state) AS state,
  ANY_VALUE(g.region) AS region,
  AVG(m.t2m) AS t2m_c,
  AVG(m.t2m_max) AS t2m_max_c,
  AVG(m.t2m_min) AS t2m_min_c,
  SUM(m.prectotcorr) AS precip_mm,
  COUNT(*) AS days,
  ANY_VALUE(g.cell_geog) AS cell_geog
FROM {ds}.met_daily AS m
JOIN {ds}.grid_cells AS g USING (cell_id)
GROUP BY year, m.cell_id
"""


def _simplified_polygons(geog: str, tolerance_m: int) -> str:
    """SQL expression: simplify `geog` part by part and keep polygons only.

    ST_SIMPLIFY on a whole multi-part shape collapses small islands and border slivers
    into lines and points, so BigQuery returns a GeometryCollection that fill maps
    mis-draw (long wedges across the map) and the islands vanish. Instead: split into
    polygon parts, leave parts under 100 km² (islands such as Lakshadweep) as they are,
    simplify the rest, and keep only polygonal results.
    """
    return f"""ST_UNION(ARRAY(
         SELECT poly
         FROM UNNEST(ST_DUMP({geog}, 2)) AS part,
              UNNEST(ST_DUMP(IF(ST_AREA(part) < 1e8, part, ST_SIMPLIFY(part, {tolerance_m})), 2)) AS poly
       ))"""


def map_geo_ctas(ds: str) -> str:
    # One row per shape a map can draw: the India outline, the 5 regions (dissolved
    # from their states) and every state/UT. Simplified so a whole level serialises
    # to a few hundred KB of GeoJSON. area_key is the stable id used in app URLs:
    # 'india', the lower-case region name, or state_key with spaces as hyphens.
    return f"""
CREATE OR REPLACE TABLE {ds}.map_geo
OPTIONS (description = "Simplified shapes for maps: India outline, regions (dissolved states), states/UTs") AS
WITH s AS (
  SELECT state, state_key, region, geog FROM {ds}.states
),
shapes AS (
  SELECT 'india' AS level, 'india' AS area_key, 'India' AS name, CAST(NULL AS STRING) AS region,
         ST_UNION_AGG(geog) AS geog
  FROM s
  UNION ALL
  -- Every column aliased and the GROUP BY qualified: `region` appears twice in this
  -- select list (as name and as parent region), so a bare GROUP BY region is ambiguous.
  SELECT 'region' AS level, LOWER(s.region) AS area_key, s.region AS name, s.region AS region,
         ST_UNION_AGG(s.geog) AS geog
  FROM s
  GROUP BY s.region
  UNION ALL
  SELECT 'state' AS level, REPLACE(s.state_key, ' ', '-') AS area_key, s.state AS name, s.region AS region,
         s.geog AS geog
  FROM s
)
SELECT level, area_key, name, region,
       {_simplified_polygons("geog", 2000)} AS geog,   -- India and regions: ~2 km tolerance
       ST_AREA(geog) / 1e6 AS area_km2,
       ST_BOUNDINGBOX(geog) AS bbox              -- for map zoom (fitBounds)
FROM shapes
WHERE level != 'state'
UNION ALL
SELECT level, area_key, name, region,
       {_simplified_polygons("geog", 1000)} AS geog,   -- states: ~1 km
       ST_AREA(geog) / 1e6 AS area_km2,
       ST_BOUNDINGBOX(geog) AS bbox
FROM shapes
WHERE level = 'state'
"""


def map_geo_quality(ds: str) -> str:
    return f"""
SELECT
  COUNTIF(level = 'india') AS india_rows,
  COUNTIF(level = 'region') AS region_rows,
  COUNTIF(level = 'state') AS state_rows,
  COUNT(*) - COUNT(DISTINCT CONCAT(level, ':', area_key)) AS duplicate_keys,
  COUNTIF(geog IS NULL OR ST_ISEMPTY(geog)) AS empty_shapes,
  COUNTIF(ST_GEOMETRYTYPE(geog) NOT IN ('ST_Polygon', 'ST_MultiPolygon')) AS non_polygonal
FROM {ds}.map_geo
"""


# (asset name, table name, CTAS builder, description)
ROLLUPS = [
    ("bq_region_monthly", "region_monthly", region_monthly_ctas, "Monthly per region (table)"),
    ("bq_region_annual", "region_annual", region_annual_ctas, "Calendar year per region (table)"),
    ("bq_region_monsoon", "region_monsoon", region_monsoon_ctas, "June-September monsoon per region and year (table)"),
    ("bq_region_annual_anomaly", "region_annual_anomaly", region_annual_anomaly_ctas,
     "Complete years vs 2010-2020 baseline per region (table)"),
    ("bq_cell_annual", "cell_annual", cell_annual_ctas, "Per cell and year with geometry, for maps (table)"),
    ("bq_map_geo", "map_geo", map_geo_ctas, "Simplified India / region / state shapes for the web app's map (table)"),
    ("bq_state_monthly", "state_monthly", state_monthly_ctas, "Monthly per state/UT (table)"),
]


def met_daily_quality(ds: str) -> str:
    return f"""
SELECT
  COUNT(*) AS row_count,
  COUNT(DISTINCT date) AS days,
  MIN(date) AS min_date,
  MAX(date) AS max_date,
  COUNTIF(t2m < -50 OR t2m > 60) AS bad_t2m,
  COUNTIF(t2m_max < t2m_min) AS bad_max_min,
  COUNTIF(prectotcorr < 0 OR prectotcorr > 1500) AS bad_precip,
  COUNTIF(t2m IS NULL) AS null_t2m,
  COUNTIF(prectotcorr IS NULL) AS null_precip
FROM {ds}.met_daily
"""
