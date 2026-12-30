"""Fake BigQuery client returning fixture rows, routed by the table a query reads."""

from __future__ import annotations

import datetime as dt
import json

from api.settings import Settings

SETTINGS = Settings(project="p", dataset="nasa_power", location="us-central1",
                    display_tz="Asia/Kolkata", max_bytes_billed=100 * 1024 * 1024, cache_ttl_seconds=3600)


def _box(x0, y0, x1, y1):
    return {"type": "Polygon", "coordinates": [[[x0, y0], [x1, y0], [x1, y1], [x0, y1], [x0, y0]]]}


# Rough stand-in rectangles laid out like India's regions (lon, lat), for tests and the smoke page.
SHAPES = {
    "india": ("india", "India", None, _box(68, 7, 97.5, 37)),
    "north": ("region", "North", "North", _box(70, 27, 84, 37)),
    "west": ("region", "West", "West", _box(68, 15, 76, 27)),
    "central": ("region", "Central", "Central", _box(76, 19, 84, 27)),
    "east": ("region", "East", "East", _box(84, 19, 97.5, 29)),
    "south": ("region", "South", "South", _box(72, 7, 84, 19)),
    # states (inside their region's rectangle)
    "odisha": ("state", "Odisha", "East", _box(84, 19, 87.5, 22.5)),
    "west-bengal": ("state", "West Bengal", "East", _box(86, 22.5, 89, 27)),
    "kerala": ("state", "Kerala", "South", _box(75, 8, 77.5, 12.5)),
    "punjab": ("state", "Punjab", "North", _box(73, 29.5, 76.5, 32.5)),
    "gujarat": ("state", "Gujarat", "West", _box(68.5, 20, 74, 24.5)),
    "madhya-pradesh": ("state", "Madhya Pradesh", "Central", _box(76.5, 21, 82, 26)),
    "chandigarh": ("state", "Chandigarh", "North", _box(76.6, 30.6, 76.9, 30.9)),
}

# {month_start: {area_key: (t2m_max_c, precip_mm, days, days_in_month, complete, geosit, cells)}}
STATE_MONTHS = {
    dt.date(2026, 12, 1): {
        "odisha": (27.9, 4.25, 17, 31, False, True, 52),
        "west-bengal": (24.3, 12.5, 17, 31, False, True, 34),
        "kerala": (31.2, 88.0, 17, 31, False, True, 18),
        "punjab": (18.6, 9.75, 17, 31, False, True, 22),
        "gujarat": (31.0, 0.5, 17, 31, False, True, 70),
        "madhya-pradesh": (26.8, 1.0, 17, 31, False, True, 120),
        "chandigarh": (19.1, 11.0, 17, 31, False, True, 2),
    },
}
STATE_NORMALS = {  # {month_num: {area_key: (t2m_max_c, precip_mm, years)}}
    12: {"odisha": (27.5, 6.0, 11), "west-bengal": (24.0, 8.0, 11), "kerala": (30.8, 60.0, 11),
         "punjab": (19.0, 14.0, 11), "gujarat": (30.5, 1.0, 11), "madhya-pradesh": (26.0, 7.0, 11),
         "chandigarh": (19.5, 16.0, 11)},
}


class Row(dict):
    def items(self):  # bigquery.Row-like
        return super().items()


class FakeJob:
    def __init__(self, rows):
        self._rows = rows

    def result(self):
        return [Row(r) for r in self._rows]


class FakeClient:
    def __init__(self, data_through=dt.date(2026, 12, 17), months=None, geo_file=None):
        self.data_through = data_through
        # Optional: a saved /api/geo response (real shapes) to serve instead of rectangles.
        self.geo_file = geo_file
        # {month_start: {region: (t2m_max_c, precip_mm, days, days_in_month, complete, geosit)}}
        self.months = months if months is not None else {
            dt.date(2026, 12, 1): {
                "India": (27.4, 18.0, 17, 31, False, True),
                "North": (19.8, 6.0, 17, 31, False, True),
                "South": (30.2, 61.0, 17, 31, False, True),
                "East": (24.9, 9.0, 17, 31, False, True),
                "West": (30.6, 2.0, 17, 31, False, True),
                "Central": (27.1, 1.0, 17, 31, False, True),
            },
            dt.date(2026, 11, 1): {
                r: (28.0 + i, 40.0 + 10 * i, 30, 30, True, False)
                for i, r in enumerate(["India", "North", "South", "East", "West", "Central"])
            },
        }
        # 2010–2020 normals per calendar month: {month_num: {region: (t2m_max_c, precip_mm, years)}}
        self.normals = {
            12: {"India": (26.5, 20.0, 11), "North": (20.3, 12.0, 11), "South": (29.4, 70.0, 11),
                 "East": (24.1, 8.0, 11), "West": (30.0, 3.0, 11), "Central": (26.6, 6.0, 11)},
            11: {r: (29.0, 45.0, 11) for r in ["India", "North", "South", "East", "West", "Central"]},
        }
        self.state_rows = [{"area_key": k, "name": v[1], "region": v[2]} for k, v in SHAPES.items() if v[0] == "state"]
        self.calls = []  # (sql, job_config)

    @staticmethod
    def _shape_row(key):
        lvl, name, region, geom = SHAPES[key]
        ring = geom["coordinates"][0]
        return {"level": lvl, "area_key": key, "name": name, "region": region,
                "geojson": json.dumps(geom), "area_km2": 123456.0,
                "xmin": ring[0][0], "ymin": ring[0][1], "xmax": ring[2][0], "ymax": ring[2][1]}

    def query(self, sql, job_config=None):
        self.calls.append((sql, job_config))
        params = {p.name: (getattr(p, "values", None) or getattr(p, "value", None)) for p in (job_config.query_parameters if job_config else [])}
        if "MAX(date)" in sql:
            return FakeJob([{"data_through": self.data_through}])
        if "level = 'state'" in sql:
            return FakeJob(sorted(self.state_rows, key=lambda r: r["name"]))
        if "state_monthly" in sql and "@month_num" in sql:
            n = STATE_NORMALS.get(params["month_num"], {})
            return FakeJob([{"area_key": k, "t2m_max_c": v[0], "precip_mm": v[1], "years": v[2]} for k, v in n.items()])
        if "state_monthly" in sql:
            m = STATE_MONTHS.get(params["month"], {})
            return FakeJob([
                {"area_key": k, "state": SHAPES[k][1], "region": SHAPES[k][2], "t2m_max_c": v[0], "t2m_c": v[0] - 6,
                 "precip_mm": v[1], "days": v[2], "days_in_month": v[3], "complete": v[4], "includes_geosit": v[5],
                 "cells": v[6]}
                for k, v in m.items()
            ])
        if "EXTRACT(MONTH FROM month) = @month_num" in sql:
            n = self.normals.get(params["month_num"], {})
            return FakeJob([{"region": r, "t2m_max_c": v[0], "precip_mm": v[1], "years": v[2]} for r, v in n.items()])
        if "map_geo" in sql and self.geo_file:
            fc = json.load(open(self.geo_file))
            return FakeJob([
                {"level": f["properties"]["level"], "area_key": f["properties"]["area_key"],
                 "name": f["properties"]["name"], "region": f["properties"]["region"],
                 "geojson": json.dumps(f["geometry"]), "area_km2": f["properties"]["area_km2"],
                 "xmin": f["properties"]["bbox"][0], "ymin": f["properties"]["bbox"][1],
                 "xmax": f["properties"]["bbox"][2], "ymax": f["properties"]["bbox"][3]}
                for f in fc["features"] if f["properties"]["level"] in params["levels"]
            ] + [self._shape_row(k) for k, v in SHAPES.items() if v[0] == "state" and "state" in params["levels"]
                 and not any(f["properties"]["level"] == "state" for f in fc["features"])])
        if "map_geo" in sql:
            return FakeJob([self._shape_row(k) for k, v in SHAPES.items() if v[0] in params["levels"]])
        if "region_monthly" in sql:
            m = self.months.get(params["month"], {})
            return FakeJob([
                {"region": r, "t2m_max_c": v[0], "t2m_c": v[0] - 6, "precip_mm": v[1], "days": v[2],
                 "days_in_month": v[3], "complete": v[4], "includes_geosit": v[5]}
                for r, v in m.items()
            ])
        raise AssertionError(f"unexpected query: {sql}")
