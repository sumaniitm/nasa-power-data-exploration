#!/usr/bin/env bash
# Build the India Weather Explorer image (viz/) for linux/amd64, push it to the same
# Artifact Registry repo as the Dagster image, and print the digest-pinned reference
# to paste into terraform/terraform.tfvars as viz_image.
#
# usage: scripts/build_and_push_viz.sh PROJECT_ID [REGION] [NAME_PREFIX]
set -euo pipefail

PROJECT_ID="${1:?usage: build_and_push_viz.sh PROJECT_ID [REGION] [NAME_PREFIX]}"
REGION="${2:-us-central1}"
PREFIX="${3:-dagster}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VIZ_DIR="${SCRIPT_DIR}/../viz"

REGISTRY="${REGION}-docker.pkg.dev"
REPO="${REGISTRY}/${PROJECT_ID}/${PREFIX}/power-viz"
TAG="$(date -u +%Y%m%d-%H%M%S)"

gcloud auth configure-docker "${REGISTRY}" --quiet

docker buildx build \
  --platform linux/amd64 \
  --provenance=false \
  --tag "${REPO}:${TAG}" \
  --push \
  "${VIZ_DIR}"

DIGEST="$(gcloud artifacts docker images describe "${REPO}:${TAG}" \
  --project "${PROJECT_ID}" --format='value(image_summary.digest)')"

echo
echo "Pushed ${REPO}:${TAG}"
echo "Add this to terraform/terraform.tfvars:"
echo
echo "viz_image = \"${REPO}@${DIGEST}\""
