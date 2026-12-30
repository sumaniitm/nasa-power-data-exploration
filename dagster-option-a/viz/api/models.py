"""Response models. FastAPI uses them for validation and for the OpenAPI docs at /docs."""

from __future__ import annotations

import datetime as dt
from typing import Literal

from pydantic import BaseModel, Field

MetricKey = Literal["temperature", "precipitation"]


class CurrentPeriodOut(BaseModel):
    year: int
    month: int
    label: str = Field(description="e.g. 'December 2026'")
    is_fallback: bool = Field(description="True when this calendar month has no data yet and the latest month with data is shown")
    today: dt.date = Field(description="Today in the display time zone")
    data_through: dt.date | None = Field(description="Latest day with data")


class PeriodOut(BaseModel):
    year: int
    month: int
    label: str
    first_day: dt.date
    last_day: dt.date
    days: int
    days_in_month: int
    complete: bool
    coverage_label: str = Field(description="e.g. '1–17 Dec (17 of 31 days)'")
    preliminary: bool = Field(description="Some days are GEOS-IT; MERRA-2 replaces them about a month later")
    is_fallback: bool
    data_through: dt.date | None


class AreaValueOut(BaseModel):
    area_key: str
    name: str
    level: Literal["india", "region", "state"]
    value: float | None
    days: int
    preliminary: bool
    region: str | None = Field(None, description="States: their region")
    cells: int | None = Field(None, description="States: grid cells the value rests on (few = coarse estimate)")


class ValuesOut(BaseModel):
    metric: MetricKey
    metric_label: str
    unit: str
    decimals: int
    period: PeriodOut
    areas: list[AreaValueOut]


class NormalOut(BaseModel):
    basis: str = Field(description="e.g. '2010–2020 average for December'")
    years: int = Field(description="Complete years in the baseline for this month")
    full_month: float | None = Field(description="Normal for the whole calendar month")
    comparable: float | None = Field(description="What the value is compared with (pro-rata to the days covered for partial rainfall totals)")
    prorated: bool


class DifferenceOut(BaseModel):
    value: float | None = Field(description="Value minus the comparable normal, in the metric's unit")
    pct: float | None = Field(description="Rainfall only: difference as a fraction of the comparable normal")
    direction: Literal["above", "below", "normal"] | None
    label: str


class AreaRefOut(BaseModel):
    area_key: str
    name: str


class AreaListItemOut(BaseModel):
    area_key: str
    name: str
    level: Literal["india", "region", "state"]
    region: str | None = Field(None, description="Region key for states (e.g. 'east')")


class SummaryOut(BaseModel):
    area_key: str
    name: str
    level: Literal["india", "region", "state"]
    metric: MetricKey
    metric_label: str
    unit: str
    decimals: int
    period: PeriodOut
    value: float | None
    days: int
    preliminary: bool
    normal: NormalOut
    difference: DifferenceOut
    india_value: float | None = Field(description="All-India value for the same period, for comparison")
    parent: AreaRefOut | None = Field(None, description="States: their region")
    parent_value: float | None = Field(None, description="States: the region's value for the same period")
    cells: int | None = Field(None, description="States: grid cells the value rests on")
    coarse: bool = Field(False, description="True when a state's value rests on very few grid cells")
    states: list[AreaRefOut] = Field(description="States/UTs in the region (all of them for India; empty for a state)")
