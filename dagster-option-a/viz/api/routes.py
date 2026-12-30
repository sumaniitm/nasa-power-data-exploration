"""JSON API under /api. Phase 1: health, geo, current period, values. Phase 2a: area summary. Phase 2b: states."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
from functools import lru_cache
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from google.cloud import bigquery

from . import periods
from .compare import compare
from .data import AREA_KEYS, BASELINE_FIRST_YEAR, BASELINE_LAST_YEAR, METRICS, REGIONS, WeatherData, area_key_for_region
from .models import (
    AreaListItemOut, AreaRefOut, AreaValueOut, CurrentPeriodOut, DifferenceOut, MetricKey, NormalOut, PeriodOut,
    SummaryOut, ValuesOut,
)
from .settings import Settings

log = logging.getLogger(__name__)
router = APIRouter()

# A state's value resting on this many grid cells or fewer is flagged as a coarse estimate
# (cells are ~55 km across; Chandigarh, Puducherry, Lakshadweep... overlap only one or two).
COARSE_MAX_CELLS = 3


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings.from_env()


@lru_cache(maxsize=1)
def get_data() -> WeatherData:
    s = get_settings()
    return WeatherData(bigquery.Client(project=s.project, location=s.location), s)


@router.get("/health", summary="Liveness/startup probe (no BigQuery call)")
def health() -> dict:
    return {"status": "ok"}


@router.get("/geo", summary="Map shapes as GeoJSON: India outline + regions, or the states of a region")
def geo(
    request: Request,
    level: Literal["region", "state"] = "region",
    region: str | None = Query(None, description="level=state: only this region's states (e.g. 'east')"),
    data: WeatherData = Depends(get_data),
) -> Response:
    if level == "region":
        fc = data.geo(["india", "region"])
    else:
        if region is not None and region not in AREA_KEYS[1:]:
            raise HTTPException(status_code=404, detail=f"Unknown region '{region}'.")
        fc = data.geo(["state"])
        if region is not None:
            fc = {"type": "FeatureCollection",
                  "features": [f for f in fc["features"] if (f["properties"]["region"] or "").lower() == region]}
    body = json.dumps(fc, separators=(",", ":"))
    etag = '"' + hashlib.sha256(body.encode()).hexdigest()[:32] + '"'
    # no-cache = "revalidate every time": the browser always asks, and gets a tiny 304 if
    # the shapes are unchanged. (max-age kept stale shapes for an hour after a deploy.)
    headers = {"ETag": etag, "Cache-Control": "private, no-cache"}
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers)
    return Response(content=body, media_type="application/geo+json", headers=headers)


@router.get("/areas", response_model=list[AreaListItemOut], summary="India, the regions and every state/UT (for pickers)")
def areas(data: WeatherData = Depends(get_data)) -> list[AreaListItemOut]:
    out = [AreaListItemOut(area_key="india", name="India", level="india")]
    out += [AreaListItemOut(area_key=r.lower(), name=r, level="region") for r in REGIONS]
    out += [AreaListItemOut(area_key=st["area_key"], name=st["name"], level="state", region=(st["region"] or "").lower())
            for st in data.states()]
    return out


@router.get("/period/current", response_model=CurrentPeriodOut, summary="The month shown by default")
def period_current(
    settings: Settings = Depends(get_settings),
    data: WeatherData = Depends(get_data),
) -> CurrentPeriodOut:
    today = periods.today_in(settings.display_tz)
    through = data.data_through()
    cur = periods.current_period(today, through)
    return CurrentPeriodOut(
        year=cur.month.year,
        month=cur.month.month,
        label=periods.month_label(cur.month),
        is_fallback=cur.is_fallback,
        today=today,
        data_through=through,
    )


def _resolve_month(year: int | None, month: int | None, settings: Settings, data: WeatherData):
    """(month_start, is_fallback, data_through) for explicit year/month, or the current period."""
    if (year is None) != (month is None):
        raise HTTPException(status_code=422, detail="Give both year and month, or neither.")
    today = periods.today_in(settings.display_tz)
    through = data.data_through()
    if year is None:
        cur = periods.current_period(today, through)
        return cur.month, cur.is_fallback, through
    month_start = dt.date(year, month, 1)
    if month_start < periods.FIRST_MONTH or month_start > periods.month_start(today):
        raise HTTPException(status_code=404, detail=f"No data for {periods.month_label(month_start)}.")
    return month_start, False, through


def _month_rows(data: WeatherData, month_start: dt.date) -> dict[str, dict]:
    by_region = {r["region"]: r for r in data.region_month(month_start)}
    if "India" not in by_region:
        raise HTTPException(status_code=404, detail=f"No data yet for {periods.month_label(month_start)}.")
    return by_region


def _period_out(month_start: dt.date, india: dict, through: dt.date | None, is_fallback: bool) -> PeriodOut:
    first, last = periods.coverage(month_start, india["days"], through)
    return PeriodOut(
        year=month_start.year,
        month=month_start.month,
        label=periods.month_label(month_start),
        first_day=first,
        last_day=last,
        days=india["days"],
        days_in_month=india["days_in_month"],
        complete=bool(india["complete"]),
        coverage_label=periods.coverage_label(month_start, india["days"], through),
        preliminary=bool(india["includes_geosit"]),
        is_fallback=is_fallback,
        data_through=through,
    )


def _rounded(v, decimals: int):
    return None if v is None else round(float(v), decimals)


@router.get("/values", response_model=ValuesOut,
            summary="Metric per region (+ India), or per state of a region, for one month")
def values(
    metric: MetricKey = "temperature",
    year: int | None = Query(None, ge=2010, le=2100, description="Defaults to the current period"),
    month: int | None = Query(None, ge=1, le=12, description="Defaults to the current period"),
    level: Literal["region", "state"] = "region",
    region: str | None = Query(None, description="level=state: only this region's states (e.g. 'east')"),
    settings: Settings = Depends(get_settings),
    data: WeatherData = Depends(get_data),
) -> ValuesOut:
    month_start, is_fallback, through = _resolve_month(year, month, settings, data)
    by_region = _month_rows(data, month_start)
    m = METRICS[metric]
    if level == "region":
        areas_out = [
            AreaValueOut(
                area_key=area_key_for_region(name),
                name=name,
                level="india" if name == "India" else "region",
                value=_rounded(r[m.column], m.decimals),
                days=r["days"],
                preliminary=bool(r["includes_geosit"]),
            )
            for name in ("India", *REGIONS)
            if (r := by_region.get(name)) is not None
        ]
    else:
        if region is not None and region not in AREA_KEYS[1:]:
            raise HTTPException(status_code=404, detail=f"Unknown region '{region}'.")
        rows = [r for r in data.state_month(month_start) if region is None or (r["region"] or "").lower() == region]
        areas_out = [
            AreaValueOut(
                area_key=r["area_key"],
                name=r["state"],
                level="state",
                value=_rounded(r[m.column], m.decimals),
                days=r["days"],
                preliminary=bool(r["includes_geosit"]),
                region=(r["region"] or "").lower(),
                cells=r["cells"],
            )
            for r in sorted(rows, key=lambda r: r["state"])
        ]
    return ValuesOut(
        metric=metric, metric_label=m.label, unit=m.unit, decimals=m.decimals,
        period=_period_out(month_start, by_region["India"], through, is_fallback), areas=areas_out,
    )


@router.get("/areas/{area}/summary", response_model=SummaryOut,
            summary="One area (India, a region or a state) for one month, compared with its 2010–2020 normal")
def area_summary(
    area: str,
    metric: MetricKey = "temperature",
    year: int | None = Query(None, ge=2010, le=2100, description="Defaults to the current period"),
    month: int | None = Query(None, ge=1, le=12, description="Defaults to the current period"),
    settings: Settings = Depends(get_settings),
    data: WeatherData = Depends(get_data),
) -> SummaryOut:
    state_meta = {st["area_key"]: st for st in data.states()}
    if area not in AREA_KEYS and area not in state_meta:
        raise HTTPException(status_code=404, detail=f"Unknown area '{area}'.")
    month_start, is_fallback, through = _resolve_month(year, month, settings, data)
    by_region = _month_rows(data, month_start)
    m = METRICS[metric]
    india_value = _rounded(by_region["India"][m.column], m.decimals)

    parent = parent_value = cells = None
    states: list[AreaRefOut] = []
    if area in AREA_KEYS:  # India or a region
        level = "india" if area == "india" else "region"
        name = "India" if area == "india" else area.capitalize()
        row = by_region.get(name)
        normals = {r["region"]: r for r in data.region_normals(month_start.month)}
        nrow = normals.get(name)
        states = [AreaRefOut(area_key=st["area_key"], name=st["name"])
                  for st in data.states() if area == "india" or st["region"] == name]
    else:  # a state/UT
        level = "state"
        meta = state_meta[area]
        name = meta["name"]
        row = next((r for r in data.state_month(month_start) if r["area_key"] == area), None)
        nrow = next((r for r in data.state_normals(month_start.month) if r["area_key"] == area), None)
        region_name = meta["region"]
        parent = AreaRefOut(area_key=region_name.lower(), name=region_name)
        parent_value = _rounded((by_region.get(region_name) or {}).get(m.column), m.decimals)
        cells = None if row is None else row["cells"]
    if row is None:
        raise HTTPException(status_code=404, detail=f"No data for {name} in {periods.month_label(month_start)}.")

    value = row[m.column]
    cmp = compare(metric, value, None if nrow is None else nrow[m.column], row["days"], row["days_in_month"], m.decimals)
    return SummaryOut(
        area_key=area,
        name=name,
        level=level,
        metric=metric,
        metric_label=m.label,
        unit=m.unit,
        decimals=m.decimals,
        period=_period_out(month_start, by_region["India"], through, is_fallback),
        value=_rounded(value, m.decimals),
        days=row["days"],
        preliminary=bool(row["includes_geosit"]),
        normal=NormalOut(
            basis=f"{BASELINE_FIRST_YEAR}–{BASELINE_LAST_YEAR} average for {month_start:%B}",
            years=0 if nrow is None else int(nrow["years"]),
            full_month=_rounded(cmp.normal_full_month, m.decimals),
            comparable=_rounded(cmp.normal_comparable, m.decimals),
            prorated=cmp.prorated,
        ),
        difference=DifferenceOut(
            value=_rounded(cmp.difference, m.decimals),
            pct=None if cmp.difference_pct is None else round(cmp.difference_pct, 4),  # fraction: 0.1126 = 11.26%
            direction=cmp.direction,
            label=cmp.label,
        ),
        india_value=india_value,
        parent=parent,
        parent_value=parent_value,
        cells=cells,
        coarse=cells is not None and cells <= COARSE_MAX_CELLS,
        states=states,
    )
