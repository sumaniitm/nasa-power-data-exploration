#!/usr/bin/env bash
# Run the India Weather Explorer locally in the same linux/amd64 image Cloud Run uses,
# against the real BigQuery dataset (read-only queries), with live reload.
#
# Uses your gcloud application-default credentials (read-only mount). viz/api and
# viz/static are mounted live: edit on the Mac, refresh the browser.
#
# usage: scripts/dev_viz_docker.sh PROJECT_ID [DATASET]
# then open http://localhost:8080   (API docs: http://localhost:8080/docs)
set -euo pipefail

PROJECT_ID="${1:?usage: scripts/dev_viz_docker.sh PROJECT_ID [DATASET]}"
DATASET="${2:-nasa_power}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ADC="${HOME}/.config/gcloud/application_default_credentials.json"
IMAGE="power-viz:dev"

if [[ ! -f "${ADC}" ]]; then
  echo "No application-default credentials found. Run: gcloud auth application-default login" >&2
  exit 1
fi

docker buildx build --platform linux/amd64 --load --tag "${IMAGE}" "${ROOT}/viz"

exec docker run --rm -it \
  --platform linux/amd64 \
  --user root \
  --publish 8080:8080 \
  --volume "${ADC}:/secrets/adc.json:ro" \
  --volume "${ROOT}/viz/api:/srv/api" \
  --volume "${ROOT}/viz/static:/srv/static" \
  --env GOOGLE_APPLICATION_CREDENTIALS=/secrets/adc.json \
  --env GOOGLE_CLOUD_PROJECT="${PROJECT_ID}" \
  --env BQ_DATASET="${DATASET}" \
  --env BQ_LOCATION=us-central1 \
  --env DISPLAY_TZ=Asia/Kolkata \
  --env CACHE_TTL_SECONDS=300 \
  "${IMAGE}" \
  uvicorn api.main:app --host 0.0.0.0 --port 8080 --reload --reload-dir /srv/api
