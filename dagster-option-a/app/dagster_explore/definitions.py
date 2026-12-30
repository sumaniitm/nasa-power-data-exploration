"""Tiny code location used to smoke-test the Option A deployment.

Materializing `number_stats` exercises the whole path:
UI (Cloud Run + IAP) -> run queue (Postgres) -> daemon (VM) -> Cloud Run job
-> GCS IO manager + GCS compute logs.
"""

import random
import statistics

import dagster as dg
from dagster_gcp import GCSPickleIOManager, GCSResource


@dg.asset(group_name="explore", description="100 random integers.")
def raw_numbers(context: dg.AssetExecutionContext) -> list[int]:
    numbers = [random.randint(0, 1_000) for _ in range(100)]
    context.log.info("Generated %d numbers", len(numbers))
    return numbers


@dg.asset(group_name="explore", description="Summary statistics of raw_numbers.")
def number_stats(context: dg.AssetExecutionContext, raw_numbers: list[int]) -> dict[str, float]:
    stats = {
        "count": float(len(raw_numbers)),
        "mean": statistics.fmean(raw_numbers),
        "stdev": statistics.pstdev(raw_numbers),
        "max": float(max(raw_numbers)),
    }
    context.add_output_metadata({k: dg.MetadataValue.float(v) for k, v in stats.items()})
    print(f"stats: {stats}")  # shows up in the GCS-backed compute logs
    return stats


explore_job = dg.define_asset_job(
    name="explore_job",
    selection=dg.AssetSelection.groups("explore"),
)

# Created STOPPED so it costs nothing until you turn it on in the UI.
daily_explore = dg.ScheduleDefinition(
    job=explore_job,
    cron_schedule="0 6 * * *",
    execution_timezone="Asia/Kolkata",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

defs = dg.Definitions(
    assets=[raw_numbers, number_stats],
    jobs=[explore_job],
    schedules=[daily_explore],
    resources={
        "io_manager": GCSPickleIOManager(
            gcs=GCSResource(project=dg.EnvVar("GOOGLE_CLOUD_PROJECT")),
            gcs_bucket=dg.EnvVar("DAGSTER_IO_BUCKET"),
            gcs_prefix="io",
        ),
    },
)
