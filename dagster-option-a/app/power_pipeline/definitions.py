"""Dagster code location `power`: NASA POWER -> India temperature & precipitation.

Run order the first time:
  1. power_reference_job   (india_states, india_grid_cells, bq_cell_state_weights)
  2. power_monthly_job     (backfill 2010-01 -> current month): extract -> met_daily -> region_daily + state_daily
  3. power_rollups_job     (region_monthly / annual / monsoon / annual_anomaly, cell_annual)
The `power_daily_refresh` schedule is RUNNING by default (a stop in the UI wins). The
roll-up tables (and `map_geo`) use AutomationCondition.eager(); `power_rollups_automation`
(running by default) rebuilds them after their inputs change and nothing upstream is missing.
"""

import os

import dagster as dg
from dagster_gcp import BigQueryResource, GCSResource

from .assets import (
    ROLLUP_ASSETS,
    bq_cell_state_weights,
    bq_met_daily,
    bq_region_daily,
    bq_state_daily,
    cell_state_weights_quality,
    india_grid_cells,
    india_states,
    map_geo_quality,
    met_daily_quality,
    power_met_daily_india,
    power_partitions,
)
from .resources import PowerConfig, PowerSource

power_reference_job = dg.define_asset_job(
    "power_reference_job",
    selection=dg.AssetSelection.assets(india_states, india_grid_cells, bq_cell_state_weights),
)

power_monthly_job = dg.define_asset_job(
    "power_monthly_job",
    selection=dg.AssetSelection.assets(power_met_daily_india, bq_met_daily, bq_region_daily, bq_state_daily),
    partitions_def=power_partitions,
)

# Normally triggered by declarative automation; this job is for the first build / manual rebuilds.
power_rollups_job = dg.define_asset_job(
    "power_rollups_job",
    selection=dg.AssetSelection.assets(*ROLLUP_ASSETS),
)


@dg.schedule(
    job=power_monthly_job,
    cron_schedule="30 7 * * *",
    execution_timezone="Asia/Kolkata",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Re-process the last 3 months daily: picks up new GEOS-IT days and MERRA-2 replacing GEOS-IT.",
)
def power_daily_refresh(context: dg.ScheduleEvaluationContext):
    keys = power_partitions.get_partition_keys(current_time=context.scheduled_execution_time)
    run_day = context.scheduled_execution_time.strftime("%Y%m%d")
    for key in keys[-3:]:
        yield dg.RunRequest(run_key=f"{key}@{run_day}", partition_key=key)


# Evaluates the roll-ups' eager() conditions. Defined explicitly (rather than relying on
# Dagster's auto-created default sensor, which starts STOPPED) and scoped to the roll-ups.
power_rollups_automation = dg.AutomationConditionSensorDefinition(
    "power_rollups_automation",
    target=dg.AssetSelection.assets(*ROLLUP_ASSETS),
    default_status=dg.DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=300,
)


defs = dg.Definitions(
    assets=[india_states, india_grid_cells, bq_cell_state_weights, power_met_daily_india, bq_met_daily,
            bq_region_daily, bq_state_daily, *ROLLUP_ASSETS],
    asset_checks=[met_daily_quality, map_geo_quality, cell_state_weights_quality],
    jobs=[power_reference_job, power_monthly_job, power_rollups_job],
    schedules=[power_daily_refresh],
    sensors=[power_rollups_automation],
    resources={
        "power": PowerConfig(
            project=dg.EnvVar("GOOGLE_CLOUD_PROJECT"),
            dataset=dg.EnvVar("DAGSTER_POWER_BQ_DATASET"),
            raw_bucket=dg.EnvVar("DAGSTER_POWER_RAW_BUCKET"),
            curated_bucket=dg.EnvVar("DAGSTER_POWER_CURATED_BUCKET"),
            prefix=os.getenv("DAGSTER_POWER_PREFIX", ""),
        ),
        "power_source": PowerSource(),
        "gcs": GCSResource(project=dg.EnvVar("GOOGLE_CLOUD_PROJECT")),
        "bigquery": BigQueryResource(
            project=dg.EnvVar("GOOGLE_CLOUD_PROJECT"),
            location=dg.EnvVar("GOOGLE_CLOUD_REGION"),
        ),
    },
)
