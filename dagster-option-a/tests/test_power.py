"""Offline tests for power_pipeline (synthetic NetCDF, fake S3/GCS/BigQuery)."""
import datetime as dt, io, os, shutil, sys, tempfile
import numpy as np, pandas as pd, pyarrow.parquet as pq, xarray as xr
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app"))
os.environ.update(GOOGLE_CLOUD_PROJECT="p", GOOGLE_CLOUD_REGION="us-central1",
                  DAGSTER_POWER_BQ_DATASET="nasa_power_dev", DAGSTER_POWER_RAW_BUCKET="raw",
                  DAGSTER_POWER_CURATED_BUCKET="cur")
from power_pipeline import constants as c, regions, sql, source

# ---------- synthetic daily file shaped like the real one (361 x 576, scalar time) ----------
def make_file(path, day, missing=()):
    lat = np.arange(-90, 90.0001, 0.5); lon = np.arange(-180, 179.4, 0.625)
    assert len(lat) == 361 and len(lon) == 576
    data = {}
    for v in c.VARIABLES:
        if v in missing: continue
        arr = np.full((361, 576), 25.0, dtype="float32")
        if v == "PRECTOTCORR": arr[:] = 3.0
        if v == "T2M_MAX": arr[:] = 32.0
        if v == "T2M_MIN": arr[:] = 18.0
        data[v] = (("lat", "lon"), arr, {"units": "C"})
    data["WS2M"] = (("lat", "lon"), np.zeros((361, 576), "float32"))
    ds = xr.Dataset(data, coords={"lat": lat, "lon": lon, "time": np.datetime64(day.isoformat())})
    ds.to_netcdf(path, engine="netcdf4")

# ---------- 1. grid + extraction ----------
grid = source.grid_cells_in_bbox()
print("bbox cells:", len(grid), "unique ids:", grid.cell_id.nunique())
assert grid.cell_id.is_unique
cells = grid.sample(1200, random_state=1)[["cell_id"]].assign(state="X", region="South")
tmp = tempfile.mkdtemp()
f = os.path.join(tmp, "power_10_daily_20250101_merra2_lst.nc"); make_file(f, dt.date(2025, 1, 1), missing=("T2MWET",))
df = source.extract_india(f, dt.date(2025, 1, 1), "merra2", cells)
print("extract rows:", len(df), "cols:", list(df.columns))
assert len(df) == 1200 and set(df.cell_id) == set(cells.cell_id)
assert df.t2mwet.isna().all() and (df.prectotcorr == 3.0).all() and str(df.t2m.dtype) == "float32"
# cell_id consistency between grid builder and extractor
merged = df.merge(grid, on="cell_id", suffixes=("", "_g"))
assert np.allclose(merged.lat, merged.lat_g) and np.allclose(merged.lon, merged.lon_g)

# ---------- 2. source choice ----------
files = {dt.date(2026, 11, 1): {"merra2": "k1", "geosit": "k1g"}, dt.date(2026, 11, 2): {"geosit": "k2"}}
chosen, missing = source.choose_files(files, [dt.date(2026, 11, d) for d in (1, 2, 3)])
assert [(x.day.day, x.source) for x in chosen] == [(1, "merra2"), (2, "geosit")] and missing == [dt.date(2026, 11, 3)]
assert len(source.month_days(dt.date(2024, 2, 1), dt.date(2030, 1, 1))) == 29
assert len(source.month_days(dt.date(2026, 11, 1), dt.date(2026, 11, 10))) == 10

# ---------- 3. regions ----------
for name, want in [("Orissa", "East"), ("NCT of Delhi", "North"), ("Andaman & Nicobar", "East"),
                   ("Dadra and Nagar Haveli and Daman and Diu", "West"), ("Uttaranchal", "North"),
                   ("Madhya Pradesh", "Central"), ("Chhattisgarh", "Central"), ("Tamil Nadu", "South"),
                   ("Arunachal Pradesh", "East"), ("Jammu & Kashmir", "North"), ("Puducherry", "South")]:
    assert regions.region_for(name) == want, (name, regions.region_for(name))
assert regions.region_for("Atlantis") is None
print("regions ok")

# ---------- 4. SQL parses as BigQuery ----------
import sqlglot
ds = "`p.nasa_power_dev`"
stmts = [sql.states_ctas(ds), sql.grid_cells_ctas(ds), sql.met_daily_quality(ds), sql.region_daily_create(ds), sql.region_daily_select(ds),
         sql.map_geo_quality(ds), sql.cell_state_weights_ctas(ds), sql.cell_state_weights_quality(ds),
         sql.state_daily_create(ds), sql.state_daily_select(ds)] + [f(ds) for _, _, f, _ in sql.ROLLUPS]
for s_ in stmts:
    sqlglot.parse_one(s_, read="bigquery")
print("sql parsed:", len(stmts))

# ---------- 5. in-process materialization with fakes ----------
import dagster as dg
from dagster_gcp import BigQueryResource, GCSResource
from power_pipeline import assets as A
from power_pipeline.definitions import defs, power_daily_refresh
from power_pipeline.resources import PowerConfig, PowerSource

SRC = {}  # key -> local file
for d in range(1, 32):
    day = dt.date(2025, 1, d)
    for src_name in ("merra2",):
        key = f"v10/daily/2025/01/power_10_daily_{day:%Y%m%d}_{src_name}_lst.nc"
        path = os.path.join(tmp, os.path.basename(key)); make_file(path, day); SRC[key] = path
    # utc files must be ignored
    SRC[f"v10/daily/2025/01/power_10_daily_{day:%Y%m%d}_merra2_utc.nc"] = path
for d in range(1, 3):  # Feb: only geosit, 2 days
    day = dt.date(2025, 2, d)
    key = f"v10/daily/2025/02/power_10_daily_{day:%Y%m%d}_geosit_lst.nc"
    path = os.path.join(tmp, os.path.basename(key)); make_file(path, day); SRC[key] = path

class FakeS3:
    def get_paginator(self, _):
        class P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in SRC if k.startswith(Prefix)]}
        return P()
    def download_file(self, bucket, key, dest): shutil.copy(SRC[key], dest)

class FakeSource(PowerSource):
    def client(self): return FakeS3()

STORE = {}
class FakeBlob:
    def __init__(self, bucket, name): self.bucket, self.name, self.custom_time = bucket, name, None
    def upload_from_filename(self, p): STORE[(self.bucket, self.name)] = open(p, "rb").read()
    def upload_from_string(self, b, content_type=None): STORE[(self.bucket, self.name)] = b
    def exists(self): return (self.bucket, self.name) in STORE
class FakeBucket:
    def __init__(self, n): self.n = n
    def blob(self, name): return FakeBlob(self.n, name)
class FakeStorage:
    def bucket(self, n): return FakeBucket(n)
class FakeGCS(GCSResource):
    def get_client(self): return FakeStorage()

QUERIES, LOADS, DESTS = [], [], []
class FakeJob:
    output_rows = 37200; job_id = "job-1"; total_bytes_processed = 123
    def result(self):
        class Res(list):
            total_rows = 186
        rows = getattr(self, "rows", [])
        return Res(type("R", (), {"items": (lambda self, r=r: list(r.items()))})() for r in rows)
class FakeBQ:
    def query(self, q, job_config=None):
        QUERIES.append(q); j = FakeJob()
        if job_config is not None and getattr(job_config, "destination", None) is not None:
            DESTS.append((str(job_config.destination), [(p.name, str(p.value)) for p in job_config.query_parameters]))
        if "SELECT cell_id, state, region" in q:
            j.rows = cells.to_dict("records")
        elif "COUNT(*) AS n" in q:
            j.rows = [{"n": 42}]
        elif "states_without_cells" in q:
            j.rows = [{"states": 36, "states_without_cells": 0, "min_cells": 2,
                       "fewest_cells": [{"state": "Chandigarh", "cells": 2, "covered_km2": 114.2}]}]
        elif "COUNT(DISTINCT area_key) AS states" in q:
            j.rows = [{"pairs": 1900, "cells": 1200, "states": 36}]
        elif "duplicate_keys" in q:
            j.rows = [{"india_rows": 1, "region_rows": 5, "state_rows": 36, "duplicate_keys": 0, "empty_shapes": 0, "non_polygonal": 0}]
        elif "COUNTIF(t2m" in q:
            j.rows = [{"row_count": 1, "days": 1, "min_date": dt.date(2025,1,1), "max_date": dt.date(2025,1,31),
                       "bad_t2m": 0, "bad_max_min": 0, "bad_precip": 0, "null_t2m": 0, "null_precip": 0}]
        else:
            j.rows = []
        return j
    def create_table(self, t, exists_ok): QUERIES.append(("create", t.table_id, t.time_partitioning.type_, t.clustering_fields))
    def load_table_from_uri(self, uri, dest, job_config): LOADS.append((uri, dest)); return FakeJob()
from contextlib import contextmanager
class FakeBigQuery(BigQueryResource):
    @contextmanager
    def get_client(self): yield FakeBQ()

# freeze "today" so Feb 2025 is the in-progress month
A._today = lambda: dt.date(2025, 2, 2)
resources = {"power": PowerConfig(project="p", dataset="nasa_power_dev", raw_bucket="raw", curated_bucket="cur", raw_retention_days=90),
             "power_source": FakeSource(), "gcs": FakeGCS(project="p"), "bigquery": FakeBigQuery(project="p")}
pkeys = ["2025-01-01", "2025-02-01"]
result = dg.materialize(
    [A.power_met_daily_india, A.bq_met_daily, A.met_daily_quality, A.india_grid_cells],
    selection=[A.power_met_daily_india, A.bq_met_daily],
    partition_key="2025-01-01",
    resources=resources,
)
assert result.success
pq_jan = STORE[("cur", "met_daily/year=2025/month=01/part-000.parquet")]
t = pq.read_table(io.BytesIO(pq_jan)).to_pandas()
print("Jan parquet rows:", len(t), "days:", t.date.nunique(), "sources:", t.source.unique().tolist())
assert len(t) == 31 * 1200 and t.date.nunique() == 31 and set(t.source) == {"merra2"}
raw_keys = [k for k in STORE if k[0] == "raw"]
print("raw copies (within 90 d of 2025-02-02):", len(raw_keys))
assert len(raw_keys) == 31  # all Jan days are within 90 days
assert LOADS[-1] == ("gs://cur/met_daily/year=2025/month=01/part-000.parquet", "p.nasa_power_dev.met_daily$202501")
checks = result.get_asset_check_evaluations()
print("check evaluations:", [(e.check_name, e.passed) for e in checks])

# multi-partition run (backfill policy path) incl. the in-progress month with 2 geosit days
from dagster import AssetSelection
result2 = dg.materialize([A.power_met_daily_india, A.india_grid_cells], selection=[A.power_met_daily_india], resources=resources,
                         tags={"dagster/asset_partition_range_start": "2025-01-01", "dagster/asset_partition_range_end": "2025-02-01"})
assert result2.success
feb = pq.read_table(io.BytesIO(STORE[("cur", "met_daily/year=2025/month=02/part-000.parquet")])).to_pandas()
print("Feb parquet rows:", len(feb), "sources:", feb.source.unique().tolist())
assert set(feb.source) == {"geosit"} and feb.date.nunique() == 2

# region_daily partition + roll-up tables
result3 = dg.materialize([A.bq_region_daily, A.bq_met_daily, A.india_grid_cells, *A.ROLLUP_ASSETS],
                         selection=[A.bq_region_daily], partition_key="2025-01-01", resources=resources)
assert result3.success
print("region_daily destination:", DESTS[-1])
assert DESTS[-1][0].endswith("region_daily$202501") and ("month_end", "2025-01-31") in DESTS[-1][1]
result4 = dg.materialize([*A.ROLLUP_ASSETS, A.bq_region_daily, A.bq_met_daily, A.india_grid_cells],
                         selection=A.ROLLUP_ASSETS, resources=resources)
assert result4.success
built = [q.split("TABLE ")[1].split()[0] for q in QUERIES if isinstance(q, str) and "CREATE OR REPLACE TABLE" in q]
print("roll-up tables built:", built)
assert len(built) == 7 and "`p.nasa_power_dev`.map_geo" in built and "`p.nasa_power_dev`.state_monthly" in built
for a in A.ROLLUP_ASSETS:
    assert a.automation_conditions_by_key[a.key] is not None

# map_geo: depends on india_states, its check runs and passes on well-formed data
assert A.india_states.key in A.bq_map_geo.asset_deps[A.bq_map_geo.key]
result5 = dg.materialize([A.bq_map_geo, A.map_geo_quality, A.india_states], selection=[A.bq_map_geo], resources=resources)
assert result5.success
geo_checks = [(e.check_name, e.passed) for e in result5.get_asset_check_evaluations()]
print("map_geo check:", geo_checks)
assert geo_checks == [("map_geo_quality", True)]

# states: every cell-state overlap as weights (+ check), then state_daily per month, then state_monthly
assert A.india_grid_cells.key in A.bq_cell_state_weights.asset_deps[A.bq_cell_state_weights.key]
result6 = dg.materialize([A.bq_cell_state_weights, A.cell_state_weights_quality, A.india_grid_cells],
                         selection=[A.bq_cell_state_weights], resources=resources)
assert result6.success
w_checks = [(e.check_name, e.passed) for e in result6.get_asset_check_evaluations()]
print("cell_state_weights check:", w_checks)
assert w_checks == [("cell_state_weights_quality", True)]
assert any("CREATE OR REPLACE TABLE `p.nasa_power_dev`.cell_state_weights" in q for q in QUERIES if isinstance(q, str))
result7 = dg.materialize([A.bq_state_daily, A.bq_met_daily, A.bq_cell_state_weights],
                         selection=[A.bq_state_daily], partition_key="2025-01-01", resources=resources)
assert result7.success
print("state_daily destination:", DESTS[-1])
assert DESTS[-1][0].endswith("state_daily$202501") and ("month_start", "2025-01-01") in DESTS[-1][1]
assert A.bq_state_daily.key in A.bq_state_monthly.asset_deps[A.bq_state_monthly.key]
assert A.bq_state_monthly in A.ROLLUP_ASSETS

# ---------- 6. definitions + schedule ----------
dg.Definitions.validate_loadable(defs)
from dagster import build_schedule_context
ctx = build_schedule_context(scheduled_execution_time=dt.datetime(2026, 12, 1, 7, 30))
reqs = list(power_daily_refresh(ctx))
print("schedule run requests:", [r.partition_key for r in reqs])
assert [r.partition_key for r in reqs] == ["2026-10-01", "2026-11-01", "2026-12-01"]
assert power_daily_refresh.default_status == dg.DefaultScheduleStatus.RUNNING
print("ALL TESTS PASSED")
