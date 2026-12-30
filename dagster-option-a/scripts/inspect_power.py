#!/usr/bin/env python3
"""Inventory of the NASA POWER datastore (s3://power-datastore, anonymous access).

Answers the questions needed to design the India ingestion:
  * which years exist under v10/daily/
  * which sources (merra2, geosit, flashflux, ...) exist per day, and their file sizes,
    for a sample of months across the archive
  * every variable (name, long_name, units, grid) in each source
  * where temperature / precipitation / soil / cloud variables live
  * what the Zarr ARD bucket (s3://nasa-power) offers for long time series

usage:  pip install boto3 xarray netCDF4
        python3 scripts/inspect_power.py            # writes ../power_inventory.md
        python3 scripts/inspect_power.py --month 2026/11 --out /tmp/inv.md
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import re
import sys
import tempfile
from pathlib import Path

import boto3
import xarray as xr
from botocore import UNSIGNED
from botocore.config import Config

DATASTORE = "power-datastore"
ARD = "nasa-power"
PREFIX = "v10/daily/"
NAME_RE = re.compile(r"power_10_daily_(\d{8})_(.+)_(utc|lst)\.nc$")
KEYWORDS = {
    "temperature": ("T2M", "TS", "TEMP"),
    "precipitation": ("PREC", "RAIN"),
    "soil": ("GWET", "SOIL", "EVLAND"),
    "cloud": ("CLOUD", "CLD"),
}

s3 = boto3.client("s3", region_name="us-west-2", config=Config(signature_version=UNSIGNED))
out_lines: list[str] = []


def emit(line: str = "") -> None:
    print(line)
    out_lines.append(line)


def list_prefixes(bucket: str, prefix: str) -> list[str]:
    result, token = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix, "Delimiter": "/"}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        result += [p["Prefix"] for p in resp.get("CommonPrefixes", [])]
        if not resp.get("IsTruncated"):
            return result
        token = resp["NextContinuationToken"]


def list_objects(bucket: str, prefix: str) -> list[dict]:
    result, token = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        result += resp.get("Contents", [])
        if not resp.get("IsTruncated"):
            return result
        token = resp["NextContinuationToken"]


def mb(n: float) -> str:
    return f"{n / 1_048_576:,.1f} MB"


def summarize_month(month: str) -> dict[tuple[str, str], dict]:
    """month = 'YYYY/MM'. Returns {(source, time_standard): {...}}."""
    objs = list_objects(DATASTORE, f"{PREFIX}{month}/")
    groups: dict[tuple[str, str], dict] = collections.defaultdict(
        lambda: {"days": set(), "bytes": [], "latest_key": None, "latest_day": ""}
    )
    other = []
    for o in objs:
        m = NAME_RE.search(o["Key"])
        if not m:
            other.append(o["Key"])
            continue
        day, source, ts = m.groups()
        g = groups[(source, ts)]
        g["days"].add(day)
        g["bytes"].append(o["Size"])
        if day >= g["latest_day"]:
            g["latest_day"], g["latest_key"] = day, o["Key"]

    emit(f"\n### {month}: {len(objs)} objects")
    if not objs:
        emit("_(empty)_")
        return {}
    emit("| source | time std | days | min day | max day | avg size | total |")
    emit("|---|---|---|---|---|---|---|")
    for (source, ts), g in sorted(groups.items()):
        days = sorted(g["days"])
        sizes = g["bytes"]
        emit(f"| {source} | {ts} | {len(days)} | {days[0]} | {days[-1]} | "
             f"{mb(sum(sizes) / len(sizes))} | {mb(sum(sizes))} |")
    if other:
        emit(f"\nUnrecognised keys (first 10): {other[:10]}")
    return groups


def describe_file(key: str) -> list[str]:
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / Path(key).name
        s3.download_file(DATASTORE, key, str(path))
        ds = xr.open_dataset(path)
        try:
            dims = ", ".join(f"{k}={v}" for k, v in ds.sizes.items())
            lat, lon = ds["lat"].values, ds["lon"].values
            emit(f"\n#### `{Path(key).name}`  ({dims}; lat {lat.min()}..{lat.max()} step "
                 f"{abs(lat[1] - lat[0]):.4g}; lon {lon.min()}..{lon.max()} step {abs(lon[1] - lon[0]):.4g})")
            emit("| variable | long_name | units |")
            emit("|---|---|---|")
            names = []
            for name, var in sorted(ds.data_vars.items()):
                names.append(name)
                emit(f"| {name} | {var.attrs.get('long_name', '')} | {var.attrs.get('units', '')} |")
            return names
        finally:
            ds.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", default=None, help="Recent month to inspect, YYYY/MM (default: latest)")
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent.parent / "power_inventory.md"))
    args = ap.parse_args()

    emit("# NASA POWER datastore inventory")
    emit(f"Generated {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M UTC} by scripts/inspect_power.py")

    # 1. Years available
    years = [p.rstrip("/").split("/")[-1] for p in list_prefixes(DATASTORE, PREFIX)]
    emit(f"\n## Years under s3://{DATASTORE}/{PREFIX}\n{len(years)} prefixes: "
         f"{years[0] if years else '-'} … {years[-1] if years else '-'}")
    emit(f"All: {', '.join(years)}")

    # 2. Sample months across the archive
    numeric_years = [y for y in years if y.isdigit()]
    latest_month = args.month
    if not latest_month and numeric_years:
        months = [p.rstrip("/").split("/")[-1] for p in list_prefixes(DATASTORE, f"{PREFIX}{numeric_years[-1]}/")]
        latest_month = f"{numeric_years[-1]}/{months[-1]}"
    samples = []
    if numeric_years:
        for y in sorted({numeric_years[0], "1984", "2000", "2015", "2024", "2025"} & set(numeric_years)):
            samples.append(f"{y}/01")
    if latest_month:
        samples.append(latest_month)

    emit("\n## Sources per month (sampled)")
    recent_groups: dict = {}
    for m in samples:
        g = summarize_month(m)
        if m == latest_month:
            recent_groups = g

    # 3. Variables per source (one file each, from the recent month)
    emit(f"\n## Variables per source (from {latest_month})")
    var_index: dict[str, list[str]] = {}
    for (source, ts), g in sorted(recent_groups.items()):
        try:
            for name in describe_file(g["latest_key"]):
                var_index.setdefault(name, []).append(f"{source}_{ts}")
        except Exception as exc:  # keep going on one bad file
            emit(f"\n#### {source}_{ts}: failed to read ({exc})")

    # 4. Variables of interest
    emit("\n## Variables of interest")
    for topic, keys in KEYWORDS.items():
        hits = sorted(n for n in var_index if any(n.upper().startswith(k) or k in n.upper() for k in keys))
        emit(f"- **{topic}**: " + (", ".join(f"`{n}` ({'/'.join(var_index[n])})" for n in hits) or "_none found_"))

    # 5. Zarr ARD bucket overview
    emit(f"\n## Zarr ARD bucket s3://{ARD}/ (top two levels)")
    try:
        for top in list_prefixes(ARD, ""):
            subs = list_prefixes(ARD, top)
            emit(f"- `{top}` → " + (", ".join(f"`{s[len(top):]}`" for s in subs[:15]) or "(objects only)"))
    except Exception as exc:
        emit(f"_failed: {exc}_")

    Path(args.out).write_text("\n".join(out_lines) + "\n")
    print(f"\nReport written to {args.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
