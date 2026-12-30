#!/usr/bin/env bash
# Build the Dagster image for linux/amd64, push it to Artifact Registry and
# print the digest-pinned reference to paste into terraform.tfvars.
#
# usage: scripts/build_and_push.sh PROJECT_ID [REGION] [NAME_PREFIX]
set -euo pipefail

PROJECT_ID="${1:?usage: build_and_push.sh PROJECT_ID [REGION] [NAME_PREFIX]}"
REGION="${2:-us-central1}"
PREFIX="${3:-dagster}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="${SCRIPT_DIR}/../app"

REGISTRY="${REGION}-docker.pkg.dev"
REPO="${REGISTRY}/${PROJECT_ID}/${PREFIX}/dagster-explore"
TAG="$(date -u +%Y%m%d-%H%M%S)"

gcloud auth configure-docker "${REGISTRY}" --quiet

docker buildx build \
  --platform linux/amd64 \
  --provenance=false \
  --tag "${REPO}:${TAG}" \
  --push \
  "${APP_DIR}"

DIGEST="$(gcloud artifacts docker images describe "${REPO}:${TAG}" \
  --project "${PROJECT_ID}" --format='value(image_summary.digest)')"

echo
echo "Pushed ${REPO}:${TAG}"
echo "Add this to terraform/terraform.tfvars:"
echo
echo "dagster_image = \"${REPO}@${DIGEST}\""
