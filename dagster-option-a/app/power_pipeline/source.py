"""Reading NASA POWER daily NetCDF files and cutting them down to India.

Pure functions (no Dagster imports) so they can be unit-tested with synthetic files.
"""

from __future__ import annotations

import calendar
import datetime as dt
import re
from dataclasses import dataclass

import numpy as np
import pandas as pd
import xarray as xr

from . import constants as c

NAME_RE = re.compile(r"power_10_daily_(\d{8})_([a-z0-9]+)_(utc|lst)\.nc$")


@dataclass(frozen=True)
class DayFile:
    day: dt.date
    source: str
    key: str

    @property
    def filename(self) -> str:
        return self.key.rsplit("/", 1)[-1]


def month_days(month_start: dt.date, today: dt.date) -> list[dt.date]:
    """All days of the month up to (and including) today."""
    last = calendar.monthrange(month_start.year, month_start.month)[1]
    days = [month_start.replace(day=d) for d in range(1, last + 1)]
    return [d for d in days if d <= today]


def list_month(s3, month_start: dt.date) -> dict[dt.date, dict[str, str]]:
    """{day: {source: key}} for TIME_STANDARD files in the month's prefix."""
    prefix = f"{c.S3_PREFIX}/{month_start:%Y}/{month_start:%m}/"
    found: dict[dt.date, dict[str, str]] = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=c.S3_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            m = NAME_RE.search(obj["Key"])
            if not m:
                continue
            day_s, source, ts = m.groups()
            if ts != c.TIME_STANDARD:
                continue
            day = dt.datetime.strptime(day_s, "%Y%m%d").date()
            found.setdefault(day, {})[source] = obj["Key"]
    return found


def choose_files(files: dict[dt.date, dict[str, str]], days: list[dt.date]) -> tuple[list[DayFile], list[dt.date]]:
    """Best available source per day (SOURCE_PRIORITY). Returns (chosen, missing_days)."""
    chosen, missing = [], []
    for day in days:
        by_source = files.get(day, {})
        for source in c.SOURCE_PRIORITY:
            if source in by_source:
                chosen.append(DayFile(day, source, by_source[source]))
                break
        else:
            missing.append(day)
    return chosen, missing


def extract_india(path: str, day: dt.date, source: str, cells: pd.DataFrame) -> pd.DataFrame:
    """Open one daily file, keep VARIABLES over the India bounding box, and
    return rows only for cells in `cells` (columns: cell_id, state, region)."""
    with xr.open_dataset(path, engine="netcdf4") as ds:
        ds = ds.sortby("lat").sortby("lon")
        present = [v for v in c.VARIABLES if v in ds.data_vars]
        sub = ds[present].sel(lat=slice(c.LAT_MIN, c.LAT_MAX), lon=slice(c.LON_MIN, c.LON_MAX))
        sub = sub.drop_vars([v for v in sub.coords if v not in ("lat", "lon")])
        df = sub.to_dataframe().reset_index()

    for var in c.VARIABLES:  # a source may lack a variable: keep the column, as NULL
        if var not in df.columns:
            df[var] = np.nan
    df = df.rename(columns=c.VARIABLES)

    lat_idx = np.rint((df["lat"].to_numpy() - c.LAT0) / c.LAT_STEP).astype("int64")
    lon_idx = np.rint((df["lon"].to_numpy() - c.LON0) / c.LON_STEP).astype("int64")
    df["cell_id"] = lat_idx * c.N_LON + lon_idx

    df = df.merge(cells[["cell_id", "state", "region"]], on="cell_id", how="inner")
    df.insert(0, "date", day)
    df["source"] = source

    value_cols = list(c.VARIABLES.values())
    df[value_cols] = df[value_cols].astype("float32")
    return df[["date", "cell_id", "lat", "lon", "state", "region", "source", *value_cols]]


def grid_cells_in_bbox() -> pd.DataFrame:
    """Grid cell centres + polygon WKT (lon/lat, planar edges) over the India bounding box."""
    lats = np.arange(c.LAT_MIN, c.LAT_MAX + 1e-9, c.LAT_STEP)
    lons = np.arange(c.LON_MIN, c.LON_MAX + 1e-9, c.LON_STEP)
    rows = []
    hl, hn = c.LAT_STEP / 2, c.LON_STEP / 2
    for lat in lats:
        for lon in lons:
            s, n, w, e = lat - hl, lat + hl, lon - hn, lon + hn
            s, n = max(s, -90.0), min(n, 90.0)
            wkt = f"POLYGON(({w} {s}, {e} {s}, {e} {n}, {w} {n}, {w} {s}))"
            rows.append({"cell_id": c.cell_id(lat, lon), "lat": float(lat), "lon": float(lon), "wkt": wkt})
    return pd.DataFrame(rows)
