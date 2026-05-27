from __future__ import annotations

import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import redis.asyncio as aioredis
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteHTTPException

from src.api.routes import router
from src.api.schemas import (
    DependenciesStatus,
    DependencyStatus,
    HealthResponse,
    QueueStats,
)
from src.core.config import get_settings
from src.db.database import AsyncSessionLocal, engine
from src.db.models import Job

APP_VERSION = "1.0.0"


# =============================================================================
# Lifespan
# =============================================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    # Release all pooled database connections on shutdown.
    await engine.dispose()


# =============================================================================
# Application
# =============================================================================

app = FastAPI(
    title="Distributed Job Processing API",
    version=APP_VERSION,
    docs_url="/api/v1/docs",
    openapi_url="/api/v1/openapi.json",
    lifespan=lifespan,
)


# =============================================================================
# Exception handlers — normalise all error bodies to ErrorResponse shape
# =============================================================================

@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request, exc: StarletteHTTPException) -> JSONResponse:
    # Routes raise HTTPException(detail=dict(...)) so the body is already shaped.
    if isinstance(exc.detail, dict):
        return JSONResponse(status_code=exc.status_code, content=exc.detail)
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": "HTTP_ERROR", "message": str(exc.detail)},
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": "VALIDATION_ERROR",
            "message": "Request validation failed",
            "details": exc.errors(),
        },
    )


# =============================================================================
# Routers
# =============================================================================

app.include_router(router)


# =============================================================================
# GET /api/v1/health
# =============================================================================

@app.get("/api/v1/health", response_model=HealthResponse, tags=["health"])
async def health() -> HealthResponse:
    settings = get_settings()
    overall = "healthy"

    # ------------------------------------------------------------------
    # PostgreSQL — simple round-trip latency check
    # ------------------------------------------------------------------
    pg_status, pg_latency_ms, pg_error = "up", None, None
    try:
        t0 = time.monotonic()
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        pg_latency_ms = round((time.monotonic() - t0) * 1000, 2)
    except SQLAlchemyError as exc:
        pg_status = "down"
        pg_error = str(exc)
        overall = "unhealthy"

    # ------------------------------------------------------------------
    # Queue stats — single GROUP BY query; not cached
    # SELECT status, COUNT(*) FROM jobs GROUP BY status
    # ------------------------------------------------------------------
    queue_stats = QueueStats(pending=0, processing=0, scheduled=0, failed=0)
    if pg_status == "up":
        async with AsyncSessionLocal() as session:
            rows = (await session.execute(
                select(Job.status, func.count().label("cnt")).group_by(Job.status)
            )).all()
        counts = {row.status: row.cnt for row in rows}
        queue_stats = QueueStats(
            pending=counts.get("pending", 0),
            processing=counts.get("processing", 0),
            scheduled=counts.get("scheduled", 0),
            failed=counts.get("failed", 0),
        )

    # ------------------------------------------------------------------
    # Redis — PING with a short connection timeout
    # ------------------------------------------------------------------
    redis_status, redis_latency_ms, redis_error = "up", None, None
    redis_client = aioredis.from_url(settings.redis_url, socket_connect_timeout=2)
    try:
        t0 = time.monotonic()
        await redis_client.ping()
        redis_latency_ms = round((time.monotonic() - t0) * 1000, 2)
    except Exception as exc:
        redis_status = "down"
        redis_error = str(exc)
        if overall == "healthy":
            overall = "degraded"   # Postgres up but Redis down = degraded
    finally:
        await redis_client.aclose()

    return HealthResponse(
        status=overall,
        timestamp=datetime.now(timezone.utc),
        version=APP_VERSION,
        dependencies=DependenciesStatus(
            postgres=DependencyStatus(
                status=pg_status,
                latency_ms=pg_latency_ms,
                error=pg_error,
            ),
            redis=DependencyStatus(
                status=redis_status,
                latency_ms=redis_latency_ms,
                error=redis_error,
            ),
        ),
        queue_stats=queue_stats,
    )
