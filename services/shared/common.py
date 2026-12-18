"""Plumbing every service needs: JSON envelope, errors, logs, metrics, health, DB, HTTP.

Edit services/shared/common.py only, then run scripts/sync_common.sh. Every service
carries its own copy, so each one still builds and runs independently.
"""
import json
import os
import sys
import time
import uuid
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Header, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import DeclarativeBase, sessionmaker
from starlette.exceptions import HTTPException

SERVICE = os.getenv("SERVICE_NAME", "service")
INTERNAL_TOKEN = os.getenv("INTERNAL_TOKEN", "dev-internal-token")
request_id: ContextVar[str] = ContextVar("request_id", default="")

REQUESTS = Counter(
    "http_requests_total", "HTTP requests", ["service", "method", "path", "status"]
)
LATENCY = Histogram(
    "http_request_duration_seconds", "HTTP request latency", ["service", "method", "path"]
)


def utcnow():
    """Naive UTC, so SQLite and PostgreSQL compare timestamps the same way."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log(message, level="INFO", **fields):
    """One JSON object per line on stdout."""
    record = {
        "time": utcnow().isoformat() + "Z",
        "level": level,
        "service": SERVICE,
        "request_id": request_id.get(),
        "message": message,
        **fields,
    }
    print(json.dumps(record, default=str), file=sys.stdout, flush=True)


# ---------- standard response format ----------
class AppError(Exception):
    def __init__(self, status, code, message, details=None):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message
        self.details = details or {}


def _meta():
    return {"service": SERVICE, "request_id": request_id.get()}


def ok(data=None, status=200):
    body = {"success": True, "data": {} if data is None else data, "meta": _meta()}
    return JSONResponse(body, status_code=status)


def fail(status, code, message, details=None):
    error = {"code": code, "message": message, "details": details or {}}
    return JSONResponse(
        {"success": False, "error": error, "meta": _meta()}, status_code=status
    )


# ---------- service-to-service calls (REST only) ----------
def call(method, url, timeout=10, **kwargs):
    """Call another service. Raises AppError when it is unreachable or says no."""
    headers = {
        "X-Internal-Token": INTERNAL_TOKEN,
        "X-Request-ID": request_id.get() or str(uuid.uuid4()),
        **kwargs.pop("headers", {}),
    }
    try:
        response = httpx.request(method, url, timeout=timeout, headers=headers, **kwargs)
    except httpx.HTTPError as exc:
        raise AppError(503, "UPSTREAM_UNREACHABLE", f"{method} {url}: {exc}") from exc
    if response.is_error:
        try:
            error = response.json()["error"]
            code, message = error["code"], error["message"]
        except (ValueError, KeyError, TypeError):
            code, message = "UPSTREAM_ERROR", f"{method} {url} -> {response.status_code}"
        raise AppError(response.status_code, code, message)
    return response


def call_json(method, url, **kwargs):
    return call(method, url, **kwargs).json()["data"]


def internal_only(x_internal_token: str = Header(default="")):
    """Dependency for endpoints that only other services may use."""
    if x_internal_token != INTERNAL_TOKEN:
        raise AppError(403, "FORBIDDEN", "Internal endpoint")


# ---------- database ----------
class Base(DeclarativeBase):
    pass


engine = create_engine(
    os.getenv("DATABASE_URL", f"sqlite:///./{SERVICE}.db"), pool_pre_ping=True
)
Session = sessionmaker(engine, expire_on_commit=False)


def init_db(attempts=30):
    """Create the tables. Retries while the database is starting, and when two
    replicas of this service try to create the same table at the same moment."""
    for attempt in range(1, attempts + 1):
        try:
            Base.metadata.create_all(engine)
            return
        except Exception as exc:
            log("database not ready", "WARN", attempt=attempt, error=str(exc)[:200])
            if attempt == attempts:
                raise
            time.sleep(2)


# ---------- application factory ----------
def make_app(title, on_startup=None):
    @asynccontextmanager
    async def lifespan(_app):
        init_db()
        if on_startup:
            on_startup()
        log("started")
        yield

    app = FastAPI(title=title, version="1.0.0", lifespan=lifespan)

    @app.middleware("http")
    async def observe(request: Request, call_next):
        request_id.set(request.headers.get("X-Request-ID") or str(uuid.uuid4()))
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except Exception as exc:
            log("unhandled error", "ERROR", error=repr(exc))
            response = fail(500, "INTERNAL_ERROR", "Unexpected error")
        seconds = time.perf_counter() - start
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        REQUESTS.labels(SERVICE, request.method, path, response.status_code).inc()
        LATENCY.labels(SERVICE, request.method, path).observe(seconds)
        response.headers["X-Request-ID"] = request_id.get()
        if path not in ("/health", "/ready", "/metrics"):
            log(
                "request",
                method=request.method,
                path=request.url.path,
                status=response.status_code,
                ms=round(seconds * 1000, 1),
            )
        return response

    @app.exception_handler(AppError)
    async def on_app_error(_request, exc):
        return fail(exc.status, exc.code, exc.message, exc.details)

    @app.exception_handler(RequestValidationError)
    async def on_validation_error(_request, exc):
        fields = {".".join(map(str, e["loc"])): e["msg"] for e in exc.errors()}
        return fail(422, "VALIDATION_ERROR", "Invalid input", fields)

    @app.exception_handler(HTTPException)
    async def on_http_error(_request, exc):
        return fail(exc.status_code, "HTTP_ERROR", str(exc.detail))

    @app.get("/health", tags=["ops"])
    def health():
        """Liveness: the process answers. Kubernetes restarts the pod if it does not."""
        return ok({"status": "UP"})

    @app.get("/ready", tags=["ops"])
    def ready():
        """Readiness: the database answers. Kubernetes sends no traffic if it does not."""
        try:
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
        except Exception as exc:
            raise AppError(503, "NOT_READY", "Database unavailable") from exc
        return ok({"status": "READY"})

    @app.get("/metrics", tags=["ops"])
    def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app
