from __future__ import annotations

import datetime as dt

import boto3
import dagster as dg
from botocore import UNSIGNED
from botocore.config import Config

from . import constants as c


class PowerConfig(dg.ConfigurableResource):
    """Where the pipeline writes. All values come from env vars set by Terraform."""

    project: str
    dataset: str
    raw_bucket: str
    curated_bucket: str
    prefix: str = ""              # "dev/" for local runs, "" in the cloud
    raw_retention_days: int = 90  # keep raw global NetCDF only for recent days
    download_workers: int = 8

    def ds(self) -> str:
        """Backtick-quoted dataset for SQL."""
        return f"`{self.project}.{self.dataset}`"

    def table(self, name: str) -> str:
        """Table id for the BigQuery client API."""
        return f"{self.project}.{self.dataset}.{name}"

    def curated_blob(self, month_start: dt.date) -> str:
        return f"{self.prefix}met_daily/year={month_start:%Y}/month={month_start:%m}/part-000.parquet"


class PowerSource(dg.ConfigurableResource):
    """Anonymous (unsigned) S3 client for the public NASA POWER bucket."""

    max_pool_connections: int = 16

    def client(self):
        return boto3.client(
            "s3",
            region_name=c.S3_REGION,
            config=Config(signature_version=UNSIGNED, max_pool_connections=self.max_pool_connections,
                          retries={"max_attempts": 8, "mode": "adaptive"}),
        )
