"""Unit tests for the health check endpoints."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

from httpx import AsyncClient


async def test_liveness_returns_ok(client: AsyncClient) -> None:
    """GET /api/v1/health should always return 200 with status=ok."""
    response = await client.get("/api/v1/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["service"] == "fluxforge-api"


async def test_readiness_with_healthy_deps(client: AsyncClient) -> None:
    """Readiness probe returns ok when DB (SQLite test) and Redis are reachable."""
    # Redis is not running in unit tests; mock it
    mock_redis = AsyncMock()
    mock_redis.ping = AsyncMock(return_value=True)
    mock_redis.aclose = AsyncMock()

    with patch(
        "app.api.v1.endpoints.health.async_redis_from_url",
        return_value=mock_redis,
    ):
        response = await client.get("/api/v1/health/ready")

    assert response.status_code == 200
    body = response.json()
    assert body["checks"]["database"] == "ok"
    assert body["checks"]["redis"] == "ok"
    assert body["status"] == "ok"


async def test_readiness_with_redis_failure(client: AsyncClient) -> None:
    """Readiness probe reports degraded when Redis is unreachable."""
    mock_redis = AsyncMock()
    mock_redis.ping = AsyncMock(side_effect=ConnectionError("Redis unreachable"))
    mock_redis.aclose = AsyncMock()

    with patch(
        "app.api.v1.endpoints.health.async_redis_from_url",
        return_value=mock_redis,
    ):
        response = await client.get("/api/v1/health/ready")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "degraded"
    assert "error" in body["checks"]["redis"]
    assert body["checks"]["database"] == "ok"
