# syntax=docker/dockerfile:1
# One image for webserver, daemon and run worker.
# Build for linux/amd64 (Cloud Run and the e2 VM are x86), even on Apple Silicon.

ARG PYTHON_VERSION=3.12
ARG CLOUD_SQL_PROXY_VERSION=2.26.0

FROM gcr.io/cloud-sql-connectors/cloud-sql-proxy:${CLOUD_SQL_PROXY_VERSION} AS proxy

FROM python:${PYTHON_VERSION}-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home

RUN groupadd --system --gid 10001 dagster \
 && useradd --system --uid 10001 --gid dagster --home-dir /opt/dagster --shell /usr/sbin/nologin dagster

COPY --from=proxy /cloud-sql-proxy /usr/local/bin/cloud-sql-proxy

WORKDIR /opt/dagster/app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY dagster_home/ /opt/dagster/dagster_home/
COPY workspace.yaml .
COPY dagster_explore/ ./dagster_explore/
COPY power_pipeline/ ./power_pipeline/
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

RUN chmod 0755 /usr/local/bin/docker-entrypoint.sh \
 && mkdir -p /opt/dagster/dagster_home/storage \
 && chown -R dagster:dagster /opt/dagster

USER dagster
EXPOSE 8080

# ENTRYPOINT stays fixed. Cloud Run job executions override only the args
# (dagster api execute_run ...), which replace CMD.
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "8080", "-w", "/opt/dagster/app/workspace.yaml"]
