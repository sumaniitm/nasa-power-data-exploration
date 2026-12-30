"""Assets: boundaries + grid (reference), monthly India extracts (GCS Parquet),
BigQuery loads, and region tables."""


import calendar
import collections
import datetime as dt
import io
import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed

import dagster as dg
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from dagster_gcp import BigQueryResource, GCSResource
from google.cloud import bigquery as bq_lib

from . import constants as c
from . import sql
from .regions import normalize, region_for
from .resources import PowerConfig, PowerSource
from .source import DayFile, choose_files, extract_india, grid_cells_in_bbox, list_month, month_days

power_partitions = dg.MonthlyPartitionsDefinition(start_date=c.START_DATE, end_offset=1)
# Backfills: up to 6 months per run, so 2010 -> today is ~34 Cloud Run executions.
power_backfill = dg.BackfillPolicy.multi_run(max_partitions_per_run=6)

_VALUE_COLS = list(c.VARIABLES.values())

PARQUET_SCHEMA = pa.schema(
    [
        ("date", pa.date32()),
        ("cell_id", pa.int64()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("state", pa.string()),
        ("region", pa.string()),
        ("source", pa.string()),
        *[(col, pa.float32()) for col in _VALUE_COLS],
    ]
)

MET_SCHEMA = [
    bq_lib.SchemaField("date", "DATE", description="Day (local solar time)"),
    bq_lib.SchemaField("cell_id", "INT64", description="Global MERRA-2 cell index"),
    bq_lib.SchemaField("lat", "FLOAT64", description="Cell centre latitude"),
    bq_lib.SchemaField("lon", "FLOAT64", description="Cell centre longitude"),
    bq_lib.SchemaField("state", "STRING", description="State/UT with the largest overlap"),
    bq_lib.SchemaField("region", "STRING", description="North/South/East/West/Central"),
    bq_lib.SchemaField("source", "STRING", description="merra2 or geosit"),
    bq_lib.SchemaField("t2m", "FLOAT64", description="Temperature at 2 m, daily mean (C)"),
    bq_lib.SchemaField("t2m_max", "FLOAT64", description="Temperature at 2 m, daily max (C)"),
    bq_lib.SchemaField("t2m_min", "FLOAT64", description="Temperature at 2 m, daily min (C)"),
    bq_lib.SchemaField("t2m_range", "FLOAT64", description="Daily temperature range (C)"),
    bq_lib.SchemaField("t2mdew", "FLOAT64", description="Dew/frost point at 2 m (C)"),
    bq_lib.SchemaField("t2mwet", "FLOAT64", description="Wet bulb temperature at 2 m (C)"),
    bq_lib.SchemaField("ts", "FLOAT64", description="Earth skin temperature (C)"),
    bq_lib.SchemaField("prectotcorr", "FLOAT64", description="Precipitation, bias-corrected (mm/day)"),
]


def _today() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


def _rows(client: bq_lib.Client, query: str) -> list[dict]:
    return [dict(row.items()) for row in client.query(query).result()]


def _md_table(rows: list[dict]) -> str:
    """Small Markdown table without the optional `tabulate` dependency."""
    if not rows:
        return "_none_"
    cols = list(rows[0])
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(str(r[c]) for c in cols) + " |" for r in rows]
    return "\n".join(lines)


def _jsonable(value):
    return value.isoformat() if isinstance(value, (dt.date, dt.datetime)) else value


# --------------------------------------------------------------------------- #
# Reference data                                                              #
# --------------------------------------------------------------------------- #
@dg.asset(
    group_name="power_reference",
    kinds={"python", "bigquery"},
    description="India states/UTs (geoBoundaries gbOpen ADM1) with region -> BigQuery `states`.",
)
def india_states(context: dg.AssetExecutionContext, power: PowerConfig, bigquery: BigQueryResource) -> dg.MaterializeResult:
    resp = requests.get(c.GEOBOUNDARIES_API, timeout=60)
    resp.raise_for_status()
    info = resp.json()
    info = info[0] if isinstance(info, list) else info
    url = info.get("simplifiedGeometryGeoJSON") or info["gjDownloadURL"]
    context.log.info("Downloading %s", url)
    gj = requests.get(url, timeout=300)
    gj.raise_for_status()

    rows, unmapped = [], []
    for feature in gj.json()["features"]:
        props = feature.get("properties", {})
        name = props.get("shapeName") or props.get("name") or ""
        region = region_for(name)
        if region is None:
            unmapped.append(name)
            continue
        rows.append(
            {
                "state": name,
                "state_key": normalize(name),
                "state_iso": props.get("shapeISO"),
                "region": region,
                "geojson": json.dumps(feature["geometry"]),
            }
        )
    if unmapped:
        raise dg.Failure(
            description=f"{len(unmapped)} boundary names have no region; add them to "
                        f"power_pipeline/regions.py (REGION_BY_STATE or ALIASES): {sorted(unmapped)}",
            metadata={"unmapped": dg.MetadataValue.json(sorted(unmapped))},
        )

    with bigquery.get_client() as client:
        client.load_table_from_json(
            rows,
            power.table("states_raw"),
            job_config=bq_lib.LoadJobConfig(
                write_disposition="WRITE_TRUNCATE",
                schema=[
                    bq_lib.SchemaField("state", "STRING"),
                    bq_lib.SchemaField("state_key", "STRING"),
                    bq_lib.SchemaField("state_iso", "STRING"),
                    bq_lib.SchemaField("region", "STRING"),
                    bq_lib.SchemaField("geojson", "STRING"),
                ],
            ),
        ).result()
        client.query(sql.states_ctas(power.ds())).result()

    by_region = collections.Counter(r["region"] for r in rows)
    return dg.MaterializeResult(
        metadata={
            "states": len(rows),
            "by_region": dg.MetadataValue.json(dict(sorted(by_region.items()))),
            "boundary_source": str(info.get("boundarySource", "")),
            "boundary_license": str(info.get("boundaryLicense", "")),
            "boundary_year": str(info.get("boundaryYearRepresented", "")),
            "geojson_url": dg.MetadataValue.url(url),
        }
    )


@dg.asset(
    deps=[india_states],
    group_name="power_reference",
    kinds={"python", "bigquery"},
    description="Grid cells overlapping India, assigned to a state/region with area weights -> BigQuery `grid_cells`.",
)
def india_grid_cells(context: dg.AssetExecutionContext, power: PowerConfig, bigquery: BigQueryResource) -> dg.MaterializeResult:
    cells = grid_cells_in_bbox()
    with bigquery.get_client() as client:
        client.load_table_from_json(
            cells.to_dict("records"),
            power.table("grid_cells_raw"),
            job_config=bq_lib.LoadJobConfig(
                write_disposition="WRITE_TRUNCATE",
                schema=[
                    bq_lib.SchemaField("cell_id", "INT64"),
                    bq_lib.SchemaField("lat", "FLOAT64"),
                    bq_lib.SchemaField("lon", "FLOAT64"),
                    bq_lib.SchemaField("wkt", "STRING"),
                ],
            ),
        ).result()
        client.query(sql.grid_cells_ctas(power.ds())).result()
        stats = _rows(
            client,
            f"""SELECT region, COUNT(*) AS cells, ROUND(SUM(india_m2) / 1e6) AS india_km2
                FROM {power.ds()}.grid_cells GROUP BY region ORDER BY region""",
        )

    total_cells = sum(s["cells"] for s in stats)
    total_km2 = sum(s["india_km2"] for s in stats)
    return dg.MaterializeResult(
        metadata={
            "bbox_cells": len(cells),
            "india_cells": total_cells,
            "india_area_km2": total_km2,  # sanity check: ~3.3M km2, depends on the boundary file
            "by_region": dg.MetadataValue.md(_md_table(stats)),
        }
    )


@dg.asset(
    deps=[india_grid_cells],
    group_name="power_reference",
    kinds={"bigquery"},
    description="Every grid cell x state overlap, as weights for state means -> BigQuery `cell_state_weights`. "
                "Unlike grid_cells (largest overlap wins), small states/UTs keep their cells.",
)
def bq_cell_state_weights(context: dg.AssetExecutionContext, power: PowerConfig, bigquery: BigQueryResource) -> dg.MaterializeResult:
    with bigquery.get_client() as client:
        job = client.query(sql.cell_state_weights_ctas(power.ds()))
        job.result()
        stats = _rows(
            client,
            f"""SELECT COUNT(*) AS pairs, COUNT(DISTINCT cell_id) AS cells, COUNT(DISTINCT area_key) AS states
                FROM {power.ds()}.cell_state_weights""",
        )[0]
    return dg.MaterializeResult(metadata={**stats, "bytes_processed": job.total_bytes_processed})


@dg.asset_check(
    asset=bq_cell_state_weights,
    description="Every state/UT must overlap at least one grid cell, or it would have no values in the app.",
)
def cell_state_weights_quality(power: PowerConfig, bigquery: BigQueryResource) -> dg.AssetCheckResult:
    with bigquery.get_client() as client:
        r = _rows(client, sql.cell_state_weights_quality(power.ds()))[0]
    fewest = [dict(x) for x in r["fewest_cells"]]
    return dg.AssetCheckResult(
        passed=r["states_without_cells"] == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "states": r["states"],
            "states_without_cells": r["states_without_cells"],
            "min_cells": r["min_cells"],
            "fewest_cells": dg.MetadataValue.md(_md_table(fewest)),
        },
    )


# --------------------------------------------------------------------------- #
# Monthly extracts: S3 NetCDF -> India Parquet in GCS (+ raw copy, last 90 d)  #
# --------------------------------------------------------------------------- #
@dg.asset(
    partitions_def=power_partitions,
    backfill_policy=power_backfill,
    deps=[india_grid_cells],
    group_name="power_met",
    kinds={"python", "gcs"},
    description="Daily temperature + precipitation for India cells, one Parquet file per month in the curated bucket. "
                "Source per day: MERRA-2 (LST), else GEOS-IT (LST).",
)
def power_met_daily_india(
    context: dg.AssetExecutionContext,
    power: PowerConfig,
    power_source: PowerSource,
    gcs: GCSResource,
    bigquery: BigQueryResource,
) -> dg.MaterializeResult:
    with bigquery.get_client() as client:
        cells = pd.DataFrame(_rows(client, f"SELECT cell_id, state, region FROM {power.ds()}.grid_cells"))
    if cells.empty:
        raise dg.Failure("grid_cells is empty: materialize india_states and india_grid_cells first.")

    s3 = power_source.client()
    storage = gcs.get_client()
    curated = storage.bucket(power.curated_bucket)
    raw = storage.bucket(power.raw_bucket)
    today = _today()
    raw_cutoff = today - dt.timedelta(days=power.raw_retention_days)

    def download(f: DayFile, tmpdir: str) -> tuple[DayFile, str]:
        """Runs in a worker thread: S3 download (+ raw copy to GCS for recent days)."""
        path = os.path.join(tmpdir, f.filename)
        s3.download_file(c.S3_BUCKET, f.key, path)
        if f.day >= raw_cutoff:
            blob = raw.blob(power.prefix + f.key)
            blob.custom_time = dt.datetime.combine(f.day, dt.time(), tzinfo=dt.timezone.utc)
            blob.upload_from_filename(path)  # lifecycle deletes it N days after Custom-Time
        return f, path

    summaries: dict[str, dict] = {}
    total_rows = 0
    for pk in context.partition_keys:
        month = dt.date.fromisoformat(pk)
        days = month_days(month, today)
        chosen, missing = choose_files(list_month(s3, month), days)
        if not chosen:
            if not days or days[-1] < today - dt.timedelta(days=7):
                raise dg.Failure(f"No {c.TIME_STANDARD} files for {pk} in s3://{c.S3_BUCKET}/{c.S3_PREFIX}")
            summaries[pk] = {"days": 0, "note": "nothing published yet"}
            continue

        frames = []
        with tempfile.TemporaryDirectory() as tmpdir, ThreadPoolExecutor(power.download_workers) as pool:
            futures = [pool.submit(download, f, tmpdir) for f in chosen]
            for fut in as_completed(futures):
                f, path = fut.result()
                # NetCDF/HDF5 is not thread-safe: parse on this thread only.
                frames.append(extract_india(path, f.day, f.source, cells))
                os.remove(path)

        df = pd.concat(frames, ignore_index=True).sort_values(["date", "cell_id"], ignore_index=True)
        buf = io.BytesIO()
        pq.write_table(pa.Table.from_pandas(df, schema=PARQUET_SCHEMA, preserve_index=False), buf, compression="zstd")
        blob_name = power.curated_blob(month)
        curated.blob(blob_name).upload_from_string(buf.getvalue(), content_type="application/vnd.apache.parquet")

        sources = collections.Counter(f.source for f in chosen)
        summaries[pk] = {
            "days": len(chosen),
            "missing_days": [d.isoformat() for d in missing],
            "sources": dict(sources),
            "rows": len(df),
            "parquet_mb": round(len(buf.getvalue()) / 1e6, 2),
            "uri": f"gs://{power.curated_bucket}/{blob_name}",
        }
        total_rows += len(df)
        context.log.info("%s: %d days %s, %d rows -> %s", pk, len(chosen), dict(sources), len(df), blob_name)

    return dg.MaterializeResult(
        metadata={
            "partitions": dg.MetadataValue.json(summaries),
            "rows": total_rows,
            "cells": len(cells),
        }
    )


# --------------------------------------------------------------------------- #
# BigQuery                                                                    #
# --------------------------------------------------------------------------- #
@dg.asset(
    partitions_def=power_partitions,
    backfill_policy=power_backfill,
    deps=[power_met_daily_india],
    group_name="power_bigquery",
    kinds={"bigquery"},
    description="BigQuery `met_daily` (monthly partitions, clustered by region/state/cell). "
                "Each Dagster partition replaces exactly one BigQuery partition.",
)
def bq_met_daily(
    context: dg.AssetExecutionContext, power: PowerConfig, gcs: GCSResource, bigquery: BigQueryResource
) -> dg.MaterializeResult:
    curated = gcs.get_client().bucket(power.curated_bucket)
    summaries: dict[str, dict] = {}
    with bigquery.get_client() as client:
        table = bq_lib.Table(power.table("met_daily"), schema=MET_SCHEMA)
        table.time_partitioning = bq_lib.TimePartitioning(type_=bq_lib.TimePartitioningType.MONTH, field="date")
        table.clustering_fields = ["region", "state", "cell_id"]
        table.description = "NASA POWER daily temperature & precipitation for India grid cells (2010 onwards)"
        client.create_table(table, exists_ok=True)

        for pk in context.partition_keys:
            month = dt.date.fromisoformat(pk)
            blob_name = power.curated_blob(month)
            if not curated.blob(blob_name).exists():
                summaries[pk] = {"rows": 0, "note": "no Parquet for this month yet"}
                continue
            job = client.load_table_from_uri(
                f"gs://{power.curated_bucket}/{blob_name}",
                f"{power.table('met_daily')}${month:%Y%m}",  # partition decorator
                job_config=bq_lib.LoadJobConfig(
                    source_format=bq_lib.SourceFormat.PARQUET,
                    write_disposition=bq_lib.WriteDisposition.WRITE_TRUNCATE,
                    schema=MET_SCHEMA,
                ),
            )
            job.result()
            summaries[pk] = {"rows": job.output_rows, "job_id": job.job_id}
            context.log.info("%s: loaded %s rows into met_daily$%s", pk, job.output_rows, f"{month:%Y%m}")

    return dg.MaterializeResult(metadata={"partitions": dg.MetadataValue.json(summaries)})


@dg.asset_check(asset=bq_met_daily, description="Whole-table sanity: physical ranges, max >= min, null counts.")
def met_daily_quality(power: PowerConfig, bigquery: BigQueryResource) -> dg.AssetCheckResult:
    with bigquery.get_client() as client:
        r = _rows(client, sql.met_daily_quality(power.ds()))[0]
    bad = r["bad_t2m"] + r["bad_max_min"] + r["bad_precip"]
    return dg.AssetCheckResult(
        passed=bad == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={k: _jsonable(v) for k, v in r.items()},
    )


@dg.asset(
    partitions_def=power_partitions,
    backfill_policy=power_backfill,
    deps=[bq_met_daily, india_grid_cells],
    group_name="power_bigquery",
    kinds={"bigquery"},
    description="BigQuery table `region_daily`: area-weighted daily means per region and for all of India. "
                "Monthly partitions; each Dagster partition overwrites one BigQuery partition.",
)
def bq_region_daily(context: dg.AssetExecutionContext, power: PowerConfig, bigquery: BigQueryResource) -> dg.MaterializeResult:
    summaries: dict[str, dict] = {}
    with bigquery.get_client() as client:
        client.query(sql.region_daily_create(power.ds())).result()
        for pk in context.partition_keys:
            month = dt.date.fromisoformat(pk)
            month_end = month.replace(day=calendar.monthrange(month.year, month.month)[1])
            job = client.query(
                sql.region_daily_select(power.ds()),
                job_config=bq_lib.QueryJobConfig(
                    destination=f"{power.table('region_daily')}${month:%Y%m}",  # partition decorator
                    write_disposition=bq_lib.WriteDisposition.WRITE_TRUNCATE,
                    query_parameters=[
                        bq_lib.ScalarQueryParameter("month_start", "DATE", month),
                        bq_lib.ScalarQueryParameter("month_end", "DATE", month_end),
                    ],
                ),
            )
            rows = job.result().total_rows
            summaries[pk] = {"rows": rows, "bytes_processed": job.total_bytes_processed, "job_id": job.job_id}
            context.log.info("%s: wrote %s rows into region_daily$%s", pk, rows, f"{month:%Y%m}")
    return dg.MaterializeResult(metadata={"partitions": dg.MetadataValue.json(summaries)})


@dg.asset(
    partitions_def=power_partitions,
    backfill_policy=power_backfill,
    deps=[bq_met_daily, bq_cell_state_weights],
    group_name="power_bigquery",
    kinds={"bigquery"},
    description="BigQuery table `state_daily`: daily means per state/UT, weighted by cell-state overlap. "
                "Monthly partitions; each Dagster partition overwrites one BigQuery partition.",
)
def bq_state_daily(context: dg.AssetExecutionContext, power: PowerConfig, bigquery: BigQueryResource) -> dg.MaterializeResult:
    summaries: dict[str, dict] = {}
    with bigquery.get_client() as client:
        client.query(sql.state_daily_create(power.ds())).result()
        for pk in context.partition_keys:
            month = dt.date.fromisoformat(pk)
            month_end = month.replace(day=calendar.monthrange(month.year, month.month)[1])
            job = client.query(
                sql.state_daily_select(power.ds()),
                job_config=bq_lib.QueryJobConfig(
                    destination=f"{power.table('state_daily')}${month:%Y%m}",  # partition decorator
                    write_disposition=bq_lib.WriteDisposition.WRITE_TRUNCATE,
                    query_parameters=[
                        bq_lib.ScalarQueryParameter("month_start", "DATE", month),
                        bq_lib.ScalarQueryParameter("month_end", "DATE", month_end),
                    ],
                ),
            )
            rows = job.result().total_rows
            summaries[pk] = {"rows": rows, "bytes_processed": job.total_bytes_processed, "job_id": job.job_id}
            context.log.info("%s: wrote %s rows into state_daily$%s", pk, rows, f"{month:%Y%m}")
    return dg.MaterializeResult(metadata={"partitions": dg.MetadataValue.json(summaries)})


def _rollup_asset(name: str, table: str, ctas, description: str, deps: list) -> dg.AssetsDefinition:
    """Unpartitioned BigQuery table rebuilt with CREATE OR REPLACE TABLE ... AS SELECT.

    AutomationCondition.eager(): rebuild automatically after any upstream partition
    is updated (and nothing upstream is missing or still running).
    """

    @dg.asset(
        name=name,
        deps=deps,
        group_name="power_bigquery",
        kinds={"bigquery"},
        description=f"{description}: `{table}`",
        automation_condition=dg.AutomationCondition.eager(),
    )
    def _rollup(context: dg.AssetExecutionContext, power: PowerConfig, bigquery: BigQueryResource) -> dg.MaterializeResult:
        with bigquery.get_client() as client:
            job = client.query(ctas(power.ds()))
            job.result()
            count = _rows(client, f"SELECT COUNT(*) AS n FROM {power.ds()}.{table}")[0]["n"]
        context.log.info("rebuilt %s: %s rows", table, count)
        return dg.MaterializeResult(
            metadata={
                "table": f"{power.project}.{power.dataset}.{table}",
                "rows": count,
                "bytes_processed": job.total_bytes_processed,
            }
        )

    return _rollup


_ROLLUP_SPECS = {name: (table, ctas, desc) for name, table, ctas, desc in sql.ROLLUPS}
_rollup_deps = {
    "bq_region_monthly": [bq_region_daily],
    "bq_region_annual": [bq_region_daily],
    "bq_region_monsoon": [bq_region_daily],
    "bq_cell_annual": [bq_met_daily, india_grid_cells],
    "bq_map_geo": [india_states],
    "bq_state_monthly": [bq_state_daily],
}
bq_region_monthly = _rollup_asset("bq_region_monthly", *_ROLLUP_SPECS["bq_region_monthly"], deps=_rollup_deps["bq_region_monthly"])
bq_region_annual = _rollup_asset("bq_region_annual", *_ROLLUP_SPECS["bq_region_annual"], deps=_rollup_deps["bq_region_annual"])
bq_region_monsoon = _rollup_asset("bq_region_monsoon", *_ROLLUP_SPECS["bq_region_monsoon"], deps=_rollup_deps["bq_region_monsoon"])
bq_region_annual_anomaly = _rollup_asset(
    "bq_region_annual_anomaly", *_ROLLUP_SPECS["bq_region_annual_anomaly"], deps=[bq_region_annual]
)
bq_cell_annual = _rollup_asset("bq_cell_annual", *_ROLLUP_SPECS["bq_cell_annual"], deps=_rollup_deps["bq_cell_annual"])
# Not weather data, but the same rebuild pattern: CTAS from `states`, eager, so the
# app's map shapes follow any boundary or region-mapping change automatically.
bq_map_geo = _rollup_asset("bq_map_geo", *_ROLLUP_SPECS["bq_map_geo"], deps=_rollup_deps["bq_map_geo"])
bq_state_monthly = _rollup_asset("bq_state_monthly", *_ROLLUP_SPECS["bq_state_monthly"], deps=_rollup_deps["bq_state_monthly"])

ROLLUP_ASSETS = [bq_region_monthly, bq_region_annual, bq_region_monsoon, bq_region_annual_anomaly, bq_cell_annual, bq_map_geo,
                 bq_state_monthly]


@dg.asset_check(
    asset=bq_map_geo,
    description="The web app relies on exactly 1 India + 5 region rows, unique keys, and non-empty, polygon-only shapes.",
)
def map_geo_quality(power: PowerConfig, bigquery: BigQueryResource) -> dg.AssetCheckResult:
    with bigquery.get_client() as client:
        r = _rows(client, sql.map_geo_quality(power.ds()))[0]
    passed = (
        r["india_rows"] == 1
        and r["region_rows"] == 5
        and r["state_rows"] > 0
        and r["duplicate_keys"] == 0
        and r["empty_shapes"] == 0
        and r["non_polygonal"] == 0  # fill maps need polygons only (no lines/points)
    )
    return dg.AssetCheckResult(passed=passed, severity=dg.AssetCheckSeverity.ERROR, metadata=dict(r))
