"""Fixed facts about the source data and the India subset."""

# --- Source: s3://power-datastore (public, anonymous, us-west-2) -------------
S3_BUCKET = "power-datastore"
S3_REGION = "us-west-2"
S3_PREFIX = "v10/daily"

# Daily meteorology sources, best first. MERRA-2 is the reanalysis of record but
# runs ~1 month behind; GEOS-IT (from 2024-01-15) fills the most recent days.
SOURCE_PRIORITY = ("merra2", "geosit")
# Local Solar Time files: daily max/min follow India's local day (UTC days
# would split Indian nights at 05:30 IST).
TIME_STANDARD = "lst"

# --- Grid: MERRA-2 / GEOS-IT, 0.5° lat x 0.625° lon --------------------------
LAT0, LAT_STEP = -90.0, 0.5
LON0, LON_STEP = -180.0, 0.625
N_LON = 576  # cells per latitude row (global)

# India bounding box, aligned to the grid, with >= 0.5° margin around India.
LAT_MIN, LAT_MAX = 6.0, 38.0
LON_MIN, LON_MAX = 67.5, 98.125

# --- Variables kept (source name -> column name in Parquet / BigQuery) -------
VARIABLES = {
    "T2M": "t2m",                # Temperature at 2 m, daily mean (°C)
    "T2M_MAX": "t2m_max",        # daily maximum (°C)
    "T2M_MIN": "t2m_min",        # daily minimum (°C)
    "T2M_RANGE": "t2m_range",    # max - min (°C)
    "T2MDEW": "t2mdew",          # dew/frost point (°C)
    "T2MWET": "t2mwet",          # wet bulb temperature (°C) - heat stress
    "TS": "ts",                  # earth skin temperature (°C)
    "PRECTOTCORR": "prectotcorr",  # bias-corrected total precipitation (mm/day)
}

# --- Boundaries -------------------------------------------------------------
GEOBOUNDARIES_API = "https://www.geoboundaries.org/api/current/gbOpen/IND/ADM1/"

# --- Partitioning -----------------------------------------------------------
START_DATE = "2010-01-01"


def cell_id(lat: float, lon: float) -> int:
    """Global cell index on the MERRA-2 grid (row-major from -90°, -180°)."""
    lat_idx = round((lat - LAT0) / LAT_STEP)
    lon_idx = round((lon - LON0) / LON_STEP)
    return lat_idx * N_LON + lon_idx
