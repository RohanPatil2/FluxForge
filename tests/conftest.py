"""
Shared pytest fixtures — FluxForge MLOps Pipeline.

Uses an in-memory SQLite database (via aiosqlite) so tests run without any
external services.  Each test function gets a completely fresh database
(new engine + new schema), guaranteeing full isolation.

Key design decisions:
    AsyncClient (httpx) replaces TestClient:
        TestClient is synchronous and wraps the ASGI app in a thread.
        AsyncClient runs inside the same event loop as the async fixtures,
        so aiosqlite connections are always bound to the correct loop.

    StaticPool:
        SQLite in-memory databases are per-connection.  StaticPool forces
        the engine to reuse a single underlying connection, so the
        ``CREATE TABLE`` commands performed during setup are visible to every
        subsequent query within the same test.

    Per-test engine:
        A new engine (and therefore a new in-memory database) is created for
        every test function.  This avoids any state leaking between tests
        without requiring explicit cleanup.
"""

from __future__ import annotations

import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.db.base import Base
from app.db.session import get_db
from app.main import app


@pytest_asyncio.fixture()
async def client() -> AsyncClient:
    """Yield an ``AsyncClient`` backed by a fresh in-memory SQLite DB.

    A new database schema is created before each test and the engine is
    disposed afterwards.  The FastAPI ``get_db`` dependency is overridden
    to use the test session factory.

    Yields:
        AsyncClient: HTTP client pointed at the ASGI app.
    """
    from app.db.models import experiment, model_registry, pipeline  # noqa: F401

    # Fresh engine per test — own StaticPool connection = own in-memory DB
    test_engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    TestSession = async_sessionmaker(
        test_engine, class_=AsyncSession, expire_on_commit=False
    )

    async def override_get_db() -> AsyncSession:
        async with TestSession() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as ac:
        yield ac

    app.dependency_overrides.clear()
    await test_engine.dispose()
