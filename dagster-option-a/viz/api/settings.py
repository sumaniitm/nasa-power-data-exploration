"""Configuration from environment variables (set by terraform/viz.tf, or by scripts/dev_viz_docker.sh)."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    project: str
    dataset: str
    location: str
    display_tz: str
    max_bytes_billed: int
    cache_ttl_seconds: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            project=os.environ["GOOGLE_CLOUD_PROJECT"],
            dataset=os.environ.get("BQ_DATASET", "nasa_power"),
            location=os.environ.get("BQ_LOCATION", "us-central1"),
            display_tz=os.environ.get("DISPLAY_TZ", "Asia/Kolkata"),
            # Guardrail: any single query that would bill more than this fails instead.
            max_bytes_billed=int(os.environ.get("MAX_BYTES_BILLED", str(100 * 1024 * 1024))),
            # Data changes once a day (07:30 IST refresh), so an hour is plenty fresh.
            cache_ttl_seconds=int(os.environ.get("CACHE_TTL_SECONDS", "3600")),
        )
