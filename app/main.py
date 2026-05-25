"""
FluxForge MLOps API — application factory.

Startup order:
1. Structured logging configured.
2. DB tables created (with retry for Docker Compose cold-start lag).
3. Redis cache backend initialised (fastapi-cache2).
4. Prometheus metrics endpoint exposed.

Shutdown order:
1. ``async_engine`` disposed — flushes all pooled DB connections.
"""

from __future__ import annotations

import time
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi_cache import FastAPICache
from fastapi_cache.backends.inmemory import InMemoryBackend
from fastapi_cache.backends.redis import RedisBackend
from prometheus_fastapi_instrumentator import Instrumentator
from redis.asyncio import from_url as async_redis_from_url

from app.api.v1.router import api_router
from app.core.config import settings
from app.core.logging import setup_logging
from app.db.session import async_engine, create_db_tables

setup_logging()
logger = structlog.get_logger(__name__)

# Initialise cache with a safe in-process backend at import time so that the
# @cache decorator always has a backend available — even during tests where
# the ASGI lifespan is not invoked (e.g. httpx ASGITransport).
# The lifespan handler upgrades this to Redis when the server actually starts.
FastAPICache.init(InMemoryBackend(), prefix="fluxforge:cache:")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage async resources across the full application lifetime."""
    logger.info("fluxforge_starting", env=settings.APP_ENV)

    # ── DB ─────────────────────────────────────────────────────────────────
    await create_db_tables()

    # ── Upgrade cache to Redis if reachable ────────────────────────────────
    try:
        redis = async_redis_from_url(
            settings.REDIS_URL,
            encoding="utf8",
            decode_responses=True,
            socket_connect_timeout=3,
        )
        await redis.ping()
        FastAPICache.init(RedisBackend(redis), prefix="fluxforge:cache:")
        logger.info("cache_backend_upgraded_to_redis", url=settings.REDIS_URL)
    except Exception as exc:
        logger.warning(
            "cache_backend_redis_unavailable_using_memory",
            error=str(exc),
        )

    logger.info("fluxforge_ready")
    yield

    # ── Cleanup ────────────────────────────────────────────────────────────
    await async_engine.dispose()
    logger.info("fluxforge_shutdown_complete")


app = FastAPI(
    title="FluxForge MLOps API",
    version="1.0.0",
    description="High-availability, async-native MLOps pipeline management platform",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# ── Middleware ──────────────────────────────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_logging_middleware(request: Request, call_next):
    """Log every HTTP request with latency in ms."""
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start) * 1000
    logger.info(
        "http_request",
        method=request.method,
        path=request.url.path,
        status=response.status_code,
        duration_ms=round(duration_ms, 2),
    )
    return response


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):
    """Return a clean 500 for any unhandled exception instead of a raw traceback."""
    logger.error(
        "unhandled_exception",
        path=request.url.path,
        error=str(exc),
        exc_info=True,
    )
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})


# ── Routes ──────────────────────────────────────────────────────────────────
app.include_router(api_router, prefix="/api/v1")

# ── Prometheus ──────────────────────────────────────────────────────────────
Instrumentator().instrument(app).expose(app, endpoint="/metrics")
