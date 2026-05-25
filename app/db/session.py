"""
Database session management — FluxForge MLOps Pipeline.

Provides two engine / session factories:

* ``async_engine`` / ``AsyncSessionLocal`` — the primary path used by every
  FastAPI request handler.  Uses asyncpg (non-blocking) so no event-loop
  thread is ever blocked waiting for a Postgres round-trip.

* ``_sync_engine`` / ``SyncSessionLocal`` — used exclusively by Alembic
  migration commands, which are synchronous by nature.  Never wire this
  into a request path.

PgBouncer compatibility notes (transaction-pool mode):
  - ``statement_cache_size=0`` and ``prepared_statement_cache_size=0`` disable
    asyncpg's per-connection prepared-statement cache.  PgBouncer reuses
    connections across clients, so server-side prepared statements would be
    visible to the wrong session without these settings.
  - ``server_settings`` passes ``application_name`` for easier PgBouncer log
    filtering.
"""

from __future__ import annotations

from typing import AsyncGenerator, Generator

import structlog
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session, sessionmaker
from tenacity import retry, stop_after_attempt, wait_exponential

from app.core.config import settings
from app.db.base import Base

logger = structlog.get_logger(__name__)


def _async_dsn(url: str) -> str:
    """Convert a ``postgresql://`` DSN to ``postgresql+asyncpg://``.

    Args:
        url: Any postgresql:// or postgres:// DSN.

    Returns:
        str: DSN with the asyncpg dialect prefix.
    """
    return (
        url.replace("postgresql://", "postgresql+asyncpg://", 1)
           .replace("postgres://", "postgresql+asyncpg://", 1)
    )


def _sync_dsn(url: str) -> str:
    """Convert an asyncpg DSN back to a plain psycopg2 DSN for Alembic.

    Args:
        url: Any DSN, potentially already prefixed with +asyncpg.

    Returns:
        str: Plain ``postgresql://`` DSN.
    """
    return (
        url.replace("postgresql+asyncpg://", "postgresql://", 1)
           .replace("postgres+asyncpg://", "postgresql://", 1)
    )


# ── Async engine (request handlers) ───────────────────────────────────────
async_engine = create_async_engine(
    _async_dsn(settings.DATABASE_URL),
    pool_size=settings.DB_POOL_SIZE,
    max_overflow=settings.DB_MAX_OVERFLOW,
    pool_recycle=settings.DB_POOL_RECYCLE,
    pool_pre_ping=True,
    echo=settings.DEBUG,
    # asyncpg: disable prepared-statement cache for PgBouncer transaction mode
    connect_args={
        "statement_cache_size": 0,
        "prepared_statement_cache_size": 0,
        "server_settings": {"application_name": "fluxforge-api"},
    },
)

AsyncSessionLocal: async_sessionmaker[AsyncSession] = async_sessionmaker(
    async_engine,
    class_=AsyncSession,
    expire_on_commit=False,  # avoid lazy-load errors after commit
)

# ── Sync engine (Alembic only) ─────────────────────────────────────────────
_sync_engine = create_engine(
    _sync_dsn(settings.DATABASE_URL),
    pool_pre_ping=True,
    pool_size=2,  # minimal pool — only used by migration scripts
)
SyncSessionLocal = sessionmaker(bind=_sync_engine, autocommit=False, autoflush=False)


# ── Table bootstrap (dev / test) ───────────────────────────────────────────
@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    reraise=True,
)
async def create_db_tables() -> None:
    """Create all ORM-mapped tables if they do not exist.

    Uses exponential-backoff retry so that transient Postgres startup
    lag (common in Docker Compose) does not fail the application boot.

    In production, prefer running ``alembic upgrade head`` instead.
    """
    from app.db.models import experiment, model_registry, pipeline  # noqa: F401

    async with async_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        # Smoke-test the connection before declaring "ready"
        await conn.execute(text("SELECT 1"))

    logger.info("db_tables_ready")


# ── FastAPI dependency ─────────────────────────────────────────────────────
async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """Yield a per-request ``AsyncSession``; roll back on unhandled exceptions.

    Usage::

        async def my_endpoint(db: Annotated[AsyncSession, Depends(get_db)]):
            ...
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


# ── Sync dependency (health check only) ───────────────────────────────────
def get_sync_db() -> Generator[Session, None, None]:
    """Yield a synchronous ``Session`` — used only by the readiness probe.

    Do NOT use this in regular request handlers; it blocks the event loop.
    """
    db = SyncSessionLocal()
    try:
        yield db
    finally:
        db.close()
