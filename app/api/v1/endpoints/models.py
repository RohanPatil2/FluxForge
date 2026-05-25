"""
Model registry endpoints — FluxForge MLOps Pipeline.

All endpoints are fully async.  Read-heavy endpoints (``list_models``,
``get_model``) are decorated with ``@cache`` to serve repeat requests from
Redis in single-digit milliseconds, bypassing DB round-trips entirely.

Cache TTLs:
    list_models → 60 s  (acceptable staleness for a model list)
    get_model   → 30 s  (per-model status changes infrequently)

Write operations (POST/PATCH/DELETE) are *not* cached; they invalidate the
cache implicitly via TTL expiry.  For immediate consistency, call
``FastAPICache.clear()`` after a write if sub-TTL freshness is required.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query
from fastapi import status as http_status
from fastapi_cache.decorator import cache
from sqlalchemy.ext.asyncio import AsyncSession

import app.services.model_service as svc
from app.db.models.model_registry import ModelStatus
from app.db.session import get_db
from app.schemas.model import ModelCreate, ModelResponse, ModelUpdate

router = APIRouter(prefix="/models", tags=["models"])
DB = Annotated[AsyncSession, Depends(get_db)]


@router.post(
    "",
    response_model=ModelResponse,
    status_code=http_status.HTTP_201_CREATED,
    summary="Register a new model in the FluxForge model registry",
)
async def register_model(payload: ModelCreate, db: DB) -> ModelResponse:
    """Persist a new model entry.

    Args:
        payload: Model metadata, framework, artifact path, and optional metrics.
        db: Injected async DB session.

    Returns:
        ModelResponse: The created model with status=staging.
    """
    return await svc.create_model(db, payload)


@router.get(
    "",
    response_model=list[ModelResponse],
    summary="List registered models with optional filtering",
)
@cache(expire=60)
async def list_models(
    db: DB,
    skip: int = Query(0, ge=0, description="Pagination offset"),
    limit: int = Query(50, ge=1, le=200, description="Page size"),
    status: ModelStatus | None = Query(None, description="Filter by model status"),
    name: str | None = Query(None, description="Case-insensitive name substring filter"),
) -> list[ModelResponse]:
    """Return a paginated, optionally-filtered list of models.

    Results are cached in Redis for 60 seconds.

    Args:
        db: Injected async DB session.
        skip: Pagination offset.
        limit: Page size.
        status: Optional status filter.
        name: Optional name substring filter.

    Returns:
        list[ModelResponse]: Matching model records.
    """
    return await svc.list_models(db, skip=skip, limit=limit, status=status, name=name)


@router.get(
    "/{model_id}",
    response_model=ModelResponse,
    summary="Retrieve a single model by ID",
)
@cache(expire=30)
async def get_model(model_id: str, db: DB) -> ModelResponse:
    """Fetch a model by UUID.  Result cached for 30 s.

    Args:
        model_id: UUID of the model.
        db: Injected async DB session.

    Returns:
        ModelResponse: The requested model.

    Raises:
        HTTPException: 404 if not found.
    """
    return await svc.get_model(db, model_id)


@router.patch(
    "/{model_id}",
    response_model=ModelResponse,
    summary="Partially update a model's metadata or status",
)
async def update_model(model_id: str, payload: ModelUpdate, db: DB) -> ModelResponse:
    """Apply a partial update.

    Args:
        model_id: UUID of the model to update.
        payload: Fields to update; omitted fields are unchanged.
        db: Injected async DB session.

    Returns:
        ModelResponse: Updated model.
    """
    return await svc.update_model(db, model_id, payload)


@router.post(
    "/{model_id}/promote",
    response_model=ModelResponse,
    summary="Promote a staging model to production",
)
async def promote_to_production(model_id: str, db: DB) -> ModelResponse:
    """Atomically promote this model and archive the previous production model.

    Args:
        model_id: UUID of the staging model to promote.
        db: Injected async DB session.

    Returns:
        ModelResponse: Promoted model with status=production.
    """
    return await svc.promote_model(db, model_id)


@router.delete(
    "/{model_id}",
    status_code=http_status.HTTP_204_NO_CONTENT,
    summary="Hard-delete a model from the registry",
)
async def delete_model(model_id: str, db: DB) -> None:
    """Permanently remove a model record.

    Args:
        model_id: UUID of the model to delete.
        db: Injected async DB session.
    """
    await svc.delete_model(db, model_id)
