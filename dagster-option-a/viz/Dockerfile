# India Weather Explorer: FastAPI API + static MapLibre frontend, one container.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY api ./api
COPY static ./static

# Non-root, no home directory, nothing writable needed. Source files may arrive
# owner-only (0600) from the build context, so make them world-readable.
RUN chmod -R a+rX /srv \
 && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin app
USER 10001

EXPOSE 8080
# Cloud Run sets PORT (8080). One process: the in-memory cache is per process, and
# request concurrency comes from FastAPI's thread pool.
CMD ["sh", "-c", "exec uvicorn api.main:app --host 0.0.0.0 --port ${PORT:-8080} --proxy-headers --forwarded-allow-ips='*' --no-server-header"]
