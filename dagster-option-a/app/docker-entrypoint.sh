#!/usr/bin/env bash
# Entrypoint for every Dagster process in this image (webserver, daemon, run worker).
#   1. Starts the Cloud SQL Auth Proxy on 127.0.0.1:5432 (private IP, IAM-authorized, TLS).
#   2. Resolves DAGSTER_PG_PASSWORD from Secret Manager if only a secret name is given (daemon VM).
#   3. Runs the command ("$@"), forwards SIGTERM, stops the proxy and exits with the command's code,
#      so Cloud Run job tasks finish cleanly.
set -euo pipefail

PROXY_PID=""

if [[ -n "${CLOUD_SQL_INSTANCE:-}" ]]; then
  /usr/local/bin/cloud-sql-proxy \
    --private-ip \
    --address 127.0.0.1 \
    --port 5432 \
    --structured-logs \
    --exit-zero-on-sigterm \
    "${CLOUD_SQL_INSTANCE}" &
  PROXY_PID=$!

  for _ in $(seq 1 60); do
    if (echo >/dev/tcp/127.0.0.1/5432) >/dev/null 2>&1; then
      break
    fi
    if ! kill -0 "${PROXY_PID}" 2>/dev/null; then
      echo "cloud-sql-proxy exited during startup" >&2
      exit 1
    fi
    sleep 0.5
  done
fi

if [[ -z "${DAGSTER_PG_PASSWORD:-}" && -n "${DAGSTER_PG_PASSWORD_SECRET:-}" ]]; then
  DAGSTER_PG_PASSWORD="$(python - <<'PY'
import os
from google.cloud import secretmanager

client = secretmanager.SecretManagerServiceClient()
name = os.environ["DAGSTER_PG_PASSWORD_SECRET"]
print(client.access_secret_version(name=name).payload.data.decode("utf-8"), end="")
PY
)"
  export DAGSTER_PG_PASSWORD
fi

if [[ $# -eq 0 ]]; then
  echo "usage: docker-entrypoint.sh <command> [args...]" >&2
  exit 64
fi

"$@" &
CHILD_PID=$!

forward_signal() {
  kill -TERM "${CHILD_PID}" 2>/dev/null || true
}
trap forward_signal TERM INT

set +e
wait "${CHILD_PID}"
RC=$?
# wait returns early when a trapped signal arrives; wait again for the real exit code.
if kill -0 "${CHILD_PID}" 2>/dev/null; then
  wait "${CHILD_PID}"
  RC=$?
fi
set -e

if [[ -n "${PROXY_PID}" ]]; then
  kill -TERM "${PROXY_PID}" 2>/dev/null || true
  wait "${PROXY_PID}" 2>/dev/null || true
fi

exit "${RC}"
