"""State / UT -> region mapping (North, South, East, West, Central).

Decisions (2026-12-01): North-East states -> East; Madhya Pradesh and
Chhattisgarh -> Central. Judgement calls: Rajasthan -> North (Zonal Council
grouping), Andaman & Nicobar -> East. Edit REGION_BY_STATE to change them, rebuild
the image, then:
  1. run `power_reference_job` (rebuilds `states` and `grid_cells`);
  2. backfill `power_monthly_job` over all partitions: `state` and `region` are
     copied onto every Parquet row and `met_daily` row, so old months keep the
     old mapping until they are re-processed;
  3. the roll-up tables then rebuild via `power_rollups_automation`
     (or run `power_rollups_job`).

Boundary files spell names differently (old/new names, "&" vs "and", "NCT of"),
so names are normalized and resolved through ALIASES before lookup.
"""

from __future__ import annotations

import re
import unicodedata

REGIONS = ("North", "South", "East", "West", "Central")

REGION_BY_STATE = {
    # North
    "jammu and kashmir": "North",
    "ladakh": "North",
    "himachal pradesh": "North",
    "punjab": "North",
    "chandigarh": "North",
    "haryana": "North",
    "delhi": "North",
    "uttarakhand": "North",
    "uttar pradesh": "North",
    "rajasthan": "North",
    # West
    "gujarat": "West",
    "maharashtra": "West",
    "goa": "West",
    "dadra and nagar haveli and daman and diu": "West",
    "dadra and nagar haveli": "West",   # pre-2020 boundary files
    "daman and diu": "West",            # pre-2020 boundary files
    # Central
    "madhya pradesh": "Central",
    "chhattisgarh": "Central",
    # East (incl. North-East)
    "bihar": "East",
    "jharkhand": "East",
    "odisha": "East",
    "west bengal": "East",
    "sikkim": "East",
    "assam": "East",
    "arunachal pradesh": "East",
    "nagaland": "East",
    "manipur": "East",
    "mizoram": "East",
    "tripura": "East",
    "meghalaya": "East",
    "andaman and nicobar islands": "East",
    # South
    "andhra pradesh": "South",
    "telangana": "South",
    "karnataka": "South",
    "tamil nadu": "South",
    "kerala": "South",
    "puducherry": "South",
    "lakshadweep": "South",
}

ALIASES = {
    "orissa": "odisha",
    "uttaranchal": "uttarakhand",
    "pondicherry": "puducherry",
    "nct of delhi": "delhi",
    "national capital territory of delhi": "delhi",
    "delhi nct": "delhi",
    "andaman and nicobar": "andaman and nicobar islands",
    "andaman nicobar islands": "andaman and nicobar islands",
    "jammu kashmir": "jammu and kashmir",
    "dadra nagar haveli": "dadra and nagar haveli",
    "dadra and nagar haveli daman and diu": "dadra and nagar haveli and daman and diu",
    "chhatisgarh": "chhattisgarh",
    "chattisgarh": "chhattisgarh",
    "tamilnadu": "tamil nadu",
    "lakshadweep islands": "lakshadweep",
}


def normalize(name: str) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = s.lower().replace("&", " and ")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    s = re.sub(r"^the ", "", s)
    s = re.sub(r" (state|union territory|ut)$", "", s)
    return ALIASES.get(s, s)


def region_for(name: str) -> str | None:
    return REGION_BY_STATE.get(normalize(name))
