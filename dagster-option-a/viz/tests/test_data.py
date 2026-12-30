import datetime as dt

import sqlglot

from api.data import WeatherData, polygons_only, ring_area_km2
from tests.fakes import SETTINGS, FakeClient


def test_queries_are_parameterised_capped_labelled_and_cached():
    client = FakeClient()
    data = WeatherData(client, SETTINGS)

    rows = data.region_month(dt.date(2026, 12, 1))
    assert {r["region"] for r in rows} == {"India", "North", "South", "East", "West", "Central"}
    sql, cfg = client.calls[-1]
    assert "@month" in sql and "2026-12" not in sql          # value travels as a parameter
    assert cfg.maximum_bytes_billed == SETTINGS.max_bytes_billed
    assert cfg.labels == {"app": "power-viz"}
    assert "`p.nasa_power.region_monthly`" in sql

    data.region_month(dt.date(2026, 12, 1))                   # cached: no second query
    assert data.queries_run == 1
    data.region_month(dt.date(2026, 11, 1))                   # different parameter: new query
    assert data.queries_run == 2


def test_geo_feature_collection():
    data = WeatherData(FakeClient(), SETTINGS)
    fc = data.geo(["india", "region"])
    assert fc["type"] == "FeatureCollection"
    levels = [f["properties"]["level"] for f in fc["features"]]
    assert levels[0] == "india" and levels.count("region") == 5
    india = fc["features"][0]["properties"]
    assert india["area_key"] == "india" and india["bbox"] == [68, 7, 97.5, 37]


def test_sql_parses_as_bigquery():
    client = FakeClient()
    data = WeatherData(client, SETTINGS)
    data.data_through(); data.geo(["india", "region"]); data.region_month(dt.date(2026, 12, 1))
    for sql, _ in client.calls:
        sqlglot.parse_one(sql, read="bigquery")


def test_polygons_only_drops_lines_and_points_from_collections():
    sq = [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]
    sq2 = [[[5, 5], [6, 5], [6, 6], [5, 6], [5, 5]]]
    gc = {"type": "GeometryCollection", "geometries": [
        {"type": "MultiPolygon", "coordinates": [sq, sq2]},
        {"type": "MultiLineString", "coordinates": [[[0, 0], [9, 9]]]},   # the long "wedge" lines
        {"type": "MultiPoint", "coordinates": [[3, 3]]},
    ]}
    assert polygons_only(gc) == {"type": "MultiPolygon", "coordinates": [sq, sq2]}
    assert polygons_only({"type": "Polygon", "coordinates": sq}) == {"type": "Polygon", "coordinates": sq}
    assert polygons_only({"type": "LineString", "coordinates": [[0, 0], [1, 1]]}) is None
    assert polygons_only({"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [0, 0]]]}) is None  # degenerate ring


def test_sliver_holes_dropped_real_enclaves_kept():
    outer = [[80, 15], [85, 15], [85, 20], [80, 20], [80, 15]]           # ~5° box
    sliver = [[83.3, 18.9], [83.3, 18.92], [83.32, 18.92], [83.32, 18.9], [83.3, 18.9]]  # ~4.6 km²
    enclave = [[81, 16], [81, 16.1], [81.1, 16.1], [81.1, 16], [81, 16]]  # ~118 km²
    assert 4 < ring_area_km2(sliver) < 6 and 100 < ring_area_km2(enclave) < 130
    g = polygons_only({"type": "Polygon", "coordinates": [outer, sliver, enclave]})
    assert g == {"type": "Polygon", "coordinates": [outer, enclave]}
