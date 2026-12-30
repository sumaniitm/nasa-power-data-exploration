"""India Weather Explorer: FastAPI app serving the JSON API (/api) and the static frontend (/)."""

from __future__ import annotations

import logging
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from google.api_core import exceptions as api_exceptions
from google.auth import exceptions as auth_exceptions

from .routes import router

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
log = logging.getLogger("api")

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"

# Same-origin only. MapLibre runs its worker from a blob: URL and sets inline styles.
CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "worker-src 'self' blob:; child-src blob:; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data: blob:; "
    "connect-src 'self'; "
    "frame-ancestors 'none'; base-uri 'none'"
)

app = FastAPI(
    title="India Weather Explorer",
    version="0.1.0",
    description="NASA POWER temperature and rainfall for India by region (BigQuery `nasa_power`).",
)


@app.middleware("http")
async def security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "same-origin")
    if not request.url.path.startswith(("/docs", "/redoc", "/openapi.json")):  # Swagger UI loads from a CDN
        response.headers.setdefault("Content-Security-Policy", CSP)
    return response


@app.exception_handler(api_exceptions.GoogleAPIError)
@app.exception_handler(auth_exceptions.GoogleAuthError)
async def data_source_error(request: Request, exc: Exception):
    """BigQuery or credential failures: clean 502 for the browser, full details in the logs."""
    log.error("data source error on %s: %r", request.url.path, exc, exc_info=exc)
    return JSONResponse(status_code=502, content={"detail": "Data source error; see server logs."})


app.include_router(router, prefix="/api")
app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
