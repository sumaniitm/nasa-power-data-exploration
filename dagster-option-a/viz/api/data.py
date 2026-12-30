"""Data layer: the only module that talks to BigQuery.

Rules (note 09, §4):
- parameterised queries only; user input never reaches SQL text;
- every query has maximum_bytes_billed and a job label (app=power-viz) for auditing;
- results are cached in memory with a TTL (data changes once a day).
"""

from __future__ import annotations

import datetime as dt
import json
import math
import logging
import threading
from dataclasses import dataclass
from typing import Any, Sequence

from cachetools import TTLCache
from google.cloud import bigquery

from .settings import Settings

log = logging.getLogger(__name__)

REGIONS = ("North", "South", "East", "West", "Central")  # display order; 'India' comes first
AREA_KEYS = ("india", *(r.lower() for r in REGIONS))       # state keys come from map_geo (WeatherData.states)

# "Normal" = the average of the same calendar month over these years (complete months only).
# Same baseline as the pipeline's region_annual_anomaly.
BASELINE_FIRST_YEAR, BASELINE_LAST_YEAR = 2010, 2020


@dataclass(frozen=True)
class Metric:
    key: str
    column: str     # column in region_monthly (fixed mapping, never user text)
    label: str
    unit: str
    decimals: int


METRICS: dict[str, Metric] = {
    # Two decimals everywhere (2026-12-22): small December rainfall made whole-mm
    # rounding hide real differences (7.6 vs 8 mm "expected by now").
    "temperature": Metric("temperature", "t2m_max_c", "Average daily high", "°C", 2),
    "precipitation": Metric("precipitation", "precip_mm", "Total rainfall", "mm", 2),
}


# Holes smaller than this are slivers where two states' boundaries don't quite meet
# in the source data (real enclaves between regions are far larger, e.g. 83 km²).
# At country zoom such a hole is under a pixel; MapLibre's tile simplification
# collapses it into a degenerate ring and the triangulation draws a large spike.
MIN_HOLE_KM2 = 50.0


def ring_area_km2(ring: list) -> float:
    """Approximate area of a lon/lat ring (planar shoelace, scaled at its mean latitude)."""
    if len(ring) < 4:
        return 0.0
    twice = sum(x1 * y2 - x2 * y1 for (x1, y1, *_), (x2, y2, *_) in zip(ring, ring[1:]))
    mean_lat = sum(pt[1] for pt in ring) / len(ring)
    return abs(twice) / 2 * 111.32 ** 2 * math.cos(math.radians(mean_lat))


def polygons_only(geometry: dict[str, Any], min_hole_km2: float = MIN_HOLE_KM2) -> dict[str, Any] | None:
    """Return just the polygonal part of a GeoJSON geometry, as Polygon or MultiPolygon.

    - ST_SIMPLIFY can collapse tiny islands and border slivers into lines and points,
      so BigQuery may return a GeometryCollection mixing MultiPolygon, MultiLineString
      and MultiPoint. MapLibre's fill layer closes and fills those lines, drawing long
      wedges across the map. Shapes for a fill map must be polygons only.
    - Sliver holes (< min_hole_km2) are dropped: see MIN_HOLE_KM2.
    """
    polys: list = []

    def collect(g: dict[str, Any]) -> None:
        t = g.get("type")
        if t == "Polygon":
            polys.append(g["coordinates"])
        elif t == "MultiPolygon":
            polys.extend(g["coordinates"])
        elif t == "GeometryCollection":
            for member in g.get("geometries", []):
                collect(member)
        # Point / LineString / Multi* of those: dropped

    collect(geometry)
    polys = [p for p in polys if p and len(p[0]) >= 4]  # a ring needs >= 4 positions
    polys = [[p[0], *[h for h in p[1:] if ring_area_km2(h) >= min_hole_km2]] for p in polys]
    if not polys:
        return None
    if len(polys) == 1:
        return {"type": "Polygon", "coordinates": polys[0]}
    return {"type": "MultiPolygon", "coordinates": polys}


def area_key_for_region(region: str) -> str:
    """region_monthly uses 'India', 'North', …; map_geo uses 'india', 'north', …"""
    return region.lower()


class WeatherData:
    def __init__(self, client: bigquery.Client, settings: Settings):
        self._client = client
        self._s = settings
        self._cache: TTLCache = TTLCache(maxsize=512, ttl=settings.cache_ttl_seconds)
        self._lock = threading.Lock()
        self.queries_run = 0  # for tests and /api/health debugging

    # ------------------------------------------------------------------ plumbing
    def _table(self, name: str) -> str:
        return f"`{self._s.project}.{self._s.dataset}.{name}`"

    def _query(self, sql: str, params: Sequence[bigquery.ScalarQueryParameter | bigquery.ArrayQueryParameter] = ()) -> list[dict[str, Any]]:
        key = (sql, tuple((p.name, json.dumps(_param_value(p), default=str)) for p in params))
        with self._lock:
            if key in self._cache:
                return self._cache[key]
        job_config = bigquery.QueryJobConfig(
            query_parameters=list(params),
            maximum_bytes_billed=self._s.max_bytes_billed,
            labels={"app": "power-viz"},
        )
        rows = [dict(r.items()) for r in self._client.query(sql, job_config=job_config).result()]
        self.queries_run += 1
        with self._lock:
            self._cache[key] = rows
        return rows

    # ------------------------------------------------------------------ queries
    def data_through(self) -> dt.date | None:
        """Latest day with data (the pipeline is usually 1–3 days behind)."""
        rows = self._query(
            f"SELECT MAX(date) AS data_through FROM {self._table('region_daily')} WHERE region = 'India'"
        )
        return rows[0]["data_through"] if rows else None

    def geo(self, levels: Sequence[str]) -> dict[str, Any]:
        """GeoJSON FeatureCollection of map_geo shapes for the given levels."""
        rows = self._query(
            f"""
            SELECT level, area_key, name, region, ST_ASGEOJSON(geog) AS geojson, area_km2,
                   bbox.xmin AS xmin, bbox.ymin AS ymin, bbox.xmax AS xmax, bbox.ymax AS ymax
            FROM {self._table('map_geo')}
            WHERE level IN UNNEST(@levels)
            """,
            [bigquery.ArrayQueryParameter("levels", "STRING", list(levels))],
        )
        features = [
            {
                "type": "Feature",
                "geometry": polygons_only(json.loads(r["geojson"])),
                "properties": {
                    "area_key": r["area_key"],
                    "name": r["name"],
                    "level": r["level"],
                    "region": r["region"],
                    "area_km2": round(r["area_km2"]),
                    "bbox": [r["xmin"], r["ymin"], r["xmax"], r["ymax"]],
                },
            }
            for r in rows
        ]
        features = [f for f in features if f["geometry"] is not None]
        order = {"india": 0, "region": 1, "state": 2}
        features.sort(key=lambda f: (order.get(f["properties"]["level"], 9), f["properties"]["name"]))
        return {"type": "FeatureCollection", "features": features}

    def region_month(self, month: dt.date) -> list[dict[str, Any]]:
        """One row per region plus 'India' for the month starting `month` (empty if no data)."""
        return self._query(
            f"""
            SELECT region, t2m_max_c, t2m_c, precip_mm, days, days_in_month, complete, includes_geosit
            FROM {self._table('region_monthly')}
            WHERE month = @month
            """,
            [bigquery.ScalarQueryParameter("month", "DATE", month)],
        )


    def region_normals(self, month_num: int) -> list[dict[str, Any]]:
        """Per region + 'India': the 2010–2020 average for calendar month `month_num` (1–12)."""
        return self._query(
            f"""
            SELECT region,
                   AVG(t2m_max_c) AS t2m_max_c,
                   AVG(precip_mm) AS precip_mm,
                   COUNT(*) AS years
            FROM {self._table('region_monthly')}
            WHERE complete
              AND EXTRACT(MONTH FROM month) = @month_num
              AND EXTRACT(YEAR FROM month) BETWEEN @first_year AND @last_year
            GROUP BY region
            """,
            [
                bigquery.ScalarQueryParameter("month_num", "INT64", month_num),
                bigquery.ScalarQueryParameter("first_year", "INT64", BASELINE_FIRST_YEAR),
                bigquery.ScalarQueryParameter("last_year", "INT64", BASELINE_LAST_YEAR),
            ],
        )

    def state_month(self, month: dt.date) -> list[dict[str, Any]]:
        """One row per state/UT for the month starting `month` (empty if no data)."""
        return self._query(
            f"""
            SELECT area_key, state, region, t2m_max_c, t2m_c, precip_mm, days, days_in_month,
                   complete, includes_geosit, cells
            FROM {self._table('state_monthly')}
            WHERE month = @month
            """,
            [bigquery.ScalarQueryParameter("month", "DATE", month)],
        )

    def state_normals(self, month_num: int) -> list[dict[str, Any]]:
        """Per state/UT: the 2010–2020 average for calendar month `month_num` (1–12)."""
        return self._query(
            f"""
            SELECT area_key,
                   AVG(t2m_max_c) AS t2m_max_c,
                   AVG(precip_mm) AS precip_mm,
                   COUNT(*) AS years
            FROM {self._table('state_monthly')}
            WHERE complete
              AND EXTRACT(MONTH FROM month) = @month_num
              AND EXTRACT(YEAR FROM month) BETWEEN @first_year AND @last_year
            GROUP BY area_key
            """,
            [
                bigquery.ScalarQueryParameter("month_num", "INT64", month_num),
                bigquery.ScalarQueryParameter("first_year", "INT64", BASELINE_FIRST_YEAR),
                bigquery.ScalarQueryParameter("last_year", "INT64", BASELINE_LAST_YEAR),
            ],
        )

    def states(self) -> list[dict[str, Any]]:
        """All states/UTs with their region (names and keys only, no shapes)."""
        return self._query(
            f"""
            SELECT area_key, name, region
            FROM {self._table('map_geo')}
            WHERE level = 'state'
            ORDER BY name
            """
        )


def _param_value(p) -> Any:
    return p.values if isinstance(p, bigquery.ArrayQueryParameter) else p.value
