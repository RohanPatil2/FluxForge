"""
Health check endpoints — FluxForge MLOps Pipeline.

GET /health       — liveness probe: always returns 200 if the process is up.
GET /health/ready — readiness probe: verifies DB and Redis connectivity.
                    Returns 200 with status="ok" or status="degraded".
                    Kubernetes / nginx upstream checks poll this endpoint;
                    a degraded response triggers traffic rerouting.
"""

from __future__ import annotations

from typing import Annotated

import structlog
from fastapi import APIRouter, Depends
from redis.asyncio import from_url as async_redis_from_url
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.session import get_db

router = APIRouter(tags=["health"])
logger = structlog.get_logger(__name__)

DB = Annotated[AsyncSession, Depends(get_db)]


@router.get("/health", summary="Liveness probe")
async def liveness() -> dict:
    """Return 200 immediately — proves the process is alive.

    Returns:
        dict: ``{"status": "ok", "service": "fluxforge-api"}``.
    """
    return {"status": "ok", "service": "fluxforge-api"}


@router.get(
    "/health/ready",
    summary="Readiness probe — checks async DB and Redis connectivity",
)
async def readiness(db: DB) -> dict:
    """Verify that downstream dependencies are reachable.

    Checks are performed concurrently where possible.  A single failed
    check sets ``overall`` to ``"degraded"`` but does not raise, allowing
    the caller to inspect which component is unhealthy.

    Args:
        db: Injected ``AsyncSession`` from the dependency.

    Returns:
        dict: Overall status and per-component check results.
    """
    checks: dict[str, str] = {}
    overall = "ok"

    # ── Database ────────────────────────────────────────────────────────────
    try:
        await db.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as exc:
        checks["database"] = f"error: {exc}"
        overall = "degraded"
        logger.error("readiness_db_failed", error=str(exc))

    # ── Redis ───────────────────────────────────────────────────────────────
    try:
        r = async_redis_from_url(settings.REDIS_URL, socket_connect_timeout=2)
        await r.ping()
        await r.aclose()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {exc}"
        overall = "degraded"
        logger.error("readiness_redis_failed", error=str(exc))

    return {"status": overall, "checks": checks}
