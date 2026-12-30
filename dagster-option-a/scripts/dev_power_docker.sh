#!/usr/bin/env bash
# Local development for the `power` code location inside the SAME linux/amd64 image
# that Cloud Run uses: no Python toolchain on the Mac (no wheel builds, no Rust/OpenSSL).
#
#   S3 (anonymous) -> GCS under dev/ (auto-deleted after 14 days) -> BigQuery nasa_power_dev
#
# Uses your gcloud application-default credentials (read-only mount) and a throwaway
# SQLite Dagster instance inside the container. app/power_pipeline is mounted live:
# edit code on the Mac, then click "Reload" in the Dagster UI.
#
# usage: scripts/dev_power_docker.sh PROJECT_ID [REGION] [NAME_PREFIX]
# then open http://localhost:3000
set -euo pipefail

PROJECT_ID="${1:?usage: scripts/dev_power_docker.sh PROJECT_ID [REGION] [NAME_PREFIX]}"
REGION="${2:-us-central1}"
PREFIX="${3:-dagster}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ADC="${HOME}/.config/gcloud/application_default_credentials.json"
IMAGE="dagster-explore:dev"

if [[ ! -f "${ADC}" ]]; then
  echo "No application-default credentials found. Run: gcloud auth application-default login" >&2
  exit 1
fi

docker buildx build --platform linux/amd64 --load --tag "${IMAGE}" "${ROOT}/app"

exec docker run --rm -it \
  --platform linux/amd64 \
  --user root \
  --publish 3000:3000 \
  --volume "${ADC}:/secrets/adc.json:ro" \
  --volume "${ROOT}/app/power_pipeline:/opt/dagster/app/power_pipeline" \
  --env GOOGLE_APPLICATION_CREDENTIALS=/secrets/adc.json \
  --env GOOGLE_CLOUD_PROJECT="${PROJECT_ID}" \
  --env GOOGLE_CLOUD_REGION="${REGION}" \
  --env DAGSTER_POWER_RAW_BUCKET="${PROJECT_ID}-${PREFIX}-power-raw" \
  --env DAGSTER_POWER_CURATED_BUCKET="${PROJECT_ID}-${PREFIX}-power-curated" \
  --env DAGSTER_POWER_BQ_DATASET="nasa_power_dev" \
  --env DAGSTER_POWER_PREFIX="dev/" \
  --env DAGSTER_HOME=/tmp/dagster-dev \
  --entrypoint bash \
  "${IMAGE}" \
  -c 'mkdir -p "$DAGSTER_HOME" && touch "$DAGSTER_HOME/dagster.yaml" && cd /opt/dagster/app && exec dagster dev -h 0.0.0.0 -p 3000 -m power_pipeline.definitions'
