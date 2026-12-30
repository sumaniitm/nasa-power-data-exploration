#!/usr/bin/env bash
# Run the `power` code location on your laptop against the real sources and sinks:
#   S3 (anonymous) -> GCS under dev/ (auto-deleted after 14 days) -> BigQuery nasa_power_dev
# Uses your gcloud application-default credentials and a local SQLite Dagster
# instance (not the cloud dagster.yaml).
#
# usage: scripts/dev_power.sh PROJECT_ID [REGION] [NAME_PREFIX]
set -euo pipefail

PROJECT_ID="${1:?usage: scripts/dev_power.sh PROJECT_ID [REGION] [NAME_PREFIX]}"
REGION="${2:-us-central1}"
PREFIX="${3:-dagster}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export GOOGLE_CLOUD_PROJECT="${PROJECT_ID}"
export GOOGLE_CLOUD_REGION="${REGION}"
export DAGSTER_POWER_RAW_BUCKET="${PROJECT_ID}-${PREFIX}-power-raw"
export DAGSTER_POWER_CURATED_BUCKET="${PROJECT_ID}-${PREFIX}-power-curated"
export DAGSTER_POWER_BQ_DATASET="nasa_power_dev"
export DAGSTER_POWER_PREFIX="dev/"

# Keep the local instance outside the Obsidian vault.
export DAGSTER_HOME="${HOME}/.dagster/power-dev"
mkdir -p "${DAGSTER_HOME}"
touch "${DAGSTER_HOME}/dagster.yaml"

cd "${ROOT}/app"
exec dagster dev -m power_pipeline.definitions
