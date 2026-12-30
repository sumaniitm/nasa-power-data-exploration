"""Run the app on fake data (no BigQuery): python -m tests.serve_fake  ->  http://127.0.0.1:8099

Set FAKE_GEO_FILE=path/to/saved_geo.json to serve real shapes (a saved /api/geo response).
Used by the browser smoke test (tests/smoke_browser.py) and handy for UI work without credentials.
The shapes are rough rectangles, not real boundaries.
"""

import datetime as dt
import os

import uvicorn

from api import periods, routes
from api.data import WeatherData
from api.main import app
from tests.fakes import SETTINGS, FakeClient

_data = WeatherData(FakeClient(geo_file=os.environ.get("FAKE_GEO_FILE")), SETTINGS)
app.dependency_overrides[routes.get_settings] = lambda: SETTINGS
app.dependency_overrides[routes.get_data] = lambda: _data
periods.today_in = lambda tz, now=None: dt.date(2026, 12, 18)

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8099, log_level="warning")
