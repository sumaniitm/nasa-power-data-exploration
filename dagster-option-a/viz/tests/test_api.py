import datetime as dt

import pytest
from fastapi.testclient import TestClient

from api import periods, routes
from api.data import WeatherData
from api.main import app
from tests.fakes import SETTINGS, FakeClient


@pytest.fixture
def client_for(monkeypatch):
    def make(today=dt.date(2026, 12, 18), fake=None):
        fake = fake or FakeClient()
        data = WeatherData(fake, SETTINGS)
        app.dependency_overrides[routes.get_settings] = lambda: SETTINGS
        app.dependency_overrides[routes.get_data] = lambda: data
        monkeypatch.setattr(periods, "today_in", lambda tz, now=None: today)
        return TestClient(app), data
    yield make
    app.dependency_overrides.clear()


def test_health_needs_no_bigquery(client_for):
    c, data = client_for()
    assert c.get("/api/health").json() == {"status": "ok"}
    assert data.queries_run == 0


def test_geo_with_etag(client_for):
    c, _ = client_for()
    r = c.get("/api/geo?level=region")
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/geo+json")
    assert len(r.json()["features"]) == 6
    assert r.headers["cache-control"] == "private, no-cache"   # deploys take effect at once
    r2 = c.get("/api/geo?level=region", headers={"If-None-Match": r.headers["etag"]})
    assert r2.status_code == 304
    states = c.get("/api/geo?level=state&region=east").json()["features"]
    assert sorted(f["properties"]["area_key"] for f in states) == ["odisha", "west-bengal"]
    assert len(c.get("/api/geo?level=state").json()["features"]) == 7
    assert c.get("/api/geo?level=state&region=atlantis").status_code == 404
    assert c.get("/api/geo?level=district").status_code == 422


def test_current_period_and_fallback(client_for):
    c, _ = client_for()
    assert c.get("/api/period/current").json()["label"] == "December 2026"
    c, _ = client_for(today=dt.date(2026, 12, 1), fake=FakeClient(data_through=dt.date(2026, 11, 30)))
    body = c.get("/api/period/current").json()
    assert body["label"] == "November 2026" and body["is_fallback"] is True


def test_values_default_is_current_month(client_for):
    c, _ = client_for()
    body = c.get("/api/values?metric=temperature").json()
    assert body["unit"] == "°C" and body["metric_label"] == "Average daily high"
    p = body["period"]
    assert p["label"] == "December 2026" and p["coverage_label"] == "1–17 Dec (17 of 31 days)"
    assert p["preliminary"] is True and p["complete"] is False
    keys = [a["area_key"] for a in body["areas"]]
    assert keys == ["india", "north", "south", "east", "west", "central"]
    assert body["areas"][0]["value"] == 27.4

    rain = c.get("/api/values?metric=precipitation").json()
    assert rain["unit"] == "mm" and rain["areas"][2]["value"] == 61.0


def test_values_explicit_month_and_errors(client_for):
    c, _ = client_for()
    nov = c.get("/api/values?metric=precipitation&year=2026&month=11").json()
    assert nov["period"]["complete"] is True and nov["period"]["coverage_label"] == "1–30 Nov"
    assert c.get("/api/values?metric=wind").status_code == 422
    assert c.get("/api/values?year=2026").status_code == 422          # month missing
    assert c.get("/api/values?year=2027&month=1").status_code == 404  # future
    assert c.get("/api/values?year=2009&month=12").status_code == 422  # before 2010 (validation)
    assert c.get("/api/values?year=2015&month=6").status_code == 404   # no rows in the fake


def test_frontend_served_with_security_headers(client_for):
    c, _ = client_for()
    r = c.get("/")
    assert r.status_code == 200 and "India Weather Explorer" in r.text
    assert "default-src 'self'" in r.headers["content-security-policy"]
    assert r.headers["x-content-type-options"] == "nosniff"
    assert c.get("/vendor/maplibre-gl/maplibre-gl.mjs").status_code == 200


def test_bigquery_failure_is_a_clean_502(client_for):
    from google.api_core import exceptions as gexc

    class Boom(FakeClient):
        def query(self, sql, job_config=None):
            raise gexc.BadRequest("Query exceeded limit for bytes billed")

    c, _ = client_for(fake=Boom())
    r = TestClient(app, raise_server_exceptions=False).get("/api/values")
    assert r.status_code == 502 and r.json() == {"detail": "Data source error; see server logs."}


def test_area_summary_region_with_normal_and_states(client_for):
    c, _ = client_for()
    t = c.get("/api/areas/east/summary?metric=temperature").json()
    assert t["name"] == "East" and t["level"] == "region" and t["value"] == 24.9
    assert t["normal"]["full_month"] == 24.1 and t["normal"]["basis"] == "2010–2020 average for December"
    assert t["normal"]["years"] == 11 and t["normal"]["prorated"] is False
    assert t["difference"]["label"] == "+0.80 °C vs normal" and t["difference"]["direction"] == "above"
    assert t["india_value"] == 27.4
    assert [s["name"] for s in t["states"]] == ["Odisha", "West Bengal"]
    assert t["parent"] is None and t["cells"] is None and t["coarse"] is False

    r = c.get("/api/areas/south/summary?metric=precipitation").json()
    # 61 mm in 17 of 31 days vs 70 mm full-month normal -> 70 * 17 / 31 = 38.39 mm pro-rata
    assert r["normal"]["prorated"] is True and r["normal"]["comparable"] == 38.39
    assert r["normal"]["full_month"] == 70.0 and r["difference"]["value"] == 22.61
    assert r["difference"]["label"] == "+58.9% vs normal (+22.61 mm) to date"


def test_area_summary_india_lists_all_states_and_errors(client_for):
    c, _ = client_for()
    i = c.get("/api/areas/india/summary").json()
    assert i["level"] == "india" and len(i["states"]) == 7
    nov = c.get("/api/areas/west/summary?metric=precipitation&year=2026&month=11").json()
    assert nov["normal"]["prorated"] is False and nov["period"]["complete"] is True
    assert c.get("/api/areas/atlantis/summary").status_code == 404
    assert c.get("/api/areas/narnia/summary").status_code == 404
    assert c.get("/api/areas/east/summary?metric=wind").status_code == 422


def test_areas_list_for_pickers(client_for):
    c, _ = client_for()
    items = c.get("/api/areas").json()
    assert items[0] == {"area_key": "india", "name": "India", "level": "india", "region": None}
    assert [i["area_key"] for i in items if i["level"] == "region"] == ["north", "south", "east", "west", "central"]
    odisha = next(i for i in items if i["area_key"] == "odisha")
    assert odisha == {"area_key": "odisha", "name": "Odisha", "level": "state", "region": "east"}


def test_state_values_for_a_region(client_for):
    c, _ = client_for()
    body = c.get("/api/values?metric=precipitation&level=state&region=east").json()
    assert [a["area_key"] for a in body["areas"]] == ["odisha", "west-bengal"]
    assert body["areas"][0] == {"area_key": "odisha", "name": "Odisha", "level": "state", "value": 4.25,
                                "days": 17, "preliminary": True, "region": "east", "cells": 52}
    assert body["period"]["label"] == "December 2026"
    assert len(c.get("/api/values?level=state").json()["areas"]) == 7
    assert c.get("/api/values?level=state&region=atlantis").status_code == 404


def test_state_summary_with_region_and_india(client_for):
    c, _ = client_for()
    s = c.get("/api/areas/odisha/summary?metric=temperature").json()
    assert s["level"] == "state" and s["name"] == "Odisha" and s["value"] == 27.9
    assert s["parent"] == {"area_key": "east", "name": "East"} and s["parent_value"] == 24.9
    assert s["india_value"] == 27.4 and s["states"] == []
    assert s["normal"]["full_month"] == 27.5 and s["difference"]["label"] == "+0.40 °C vs normal"
    assert s["cells"] == 52 and s["coarse"] is False

    r = c.get("/api/areas/odisha/summary?metric=precipitation").json()
    # 4.25 mm in 17 of 31 days vs 6 mm normal -> 6 * 17 / 31 = 3.29 mm expected by now
    assert r["normal"]["comparable"] == 3.29 and r["difference"]["value"] == 0.96

    small = c.get("/api/areas/chandigarh/summary").json()
    assert small["cells"] == 2 and small["coarse"] is True and small["parent"]["area_key"] == "north"
