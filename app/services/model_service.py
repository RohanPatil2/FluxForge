"""
Model registry service — FluxForge MLOps Pipeline.

All public functions are ``async`` and accept an ``AsyncSession``.
The service layer contains all business logic; endpoints are thin wrappers.
"""

from __future__ import annotations

from typing import Sequence

import structlog
from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm.attributes import flag_modified

from app.db.models.model_registry import MLModel, ModelStatus
from app.schemas.model import ModelCreate, ModelUpdate

logger = structlog.get_logger(__name__)


async def create_model(db: AsyncSession, payload: ModelCreate) -> MLModel:
    """Persist a new model entry in the registry.

    Args:
        db: Active async database session.
        payload: Validated model creation payload.

    Returns:
        MLModel: The newly created ORM object, refreshed from DB.
    """
    model = MLModel(**payload.model_dump())
    db.add(model)
    await db.commit()
    await db.refresh(model)
    logger.info("model_registered", model_id=model.id, name=model.name, version=model.version)
    return model


async def list_models(
    db: AsyncSession,
    skip: int = 0,
    limit: int = 50,
    status: ModelStatus | None = None,
    name: str | None = None,
) -> Sequence[MLModel]:
    """Return a paginated, optionally-filtered list of registered models.

    Args:
        db: Active async database session.
        skip: Number of rows to skip (pagination offset).
        limit: Maximum rows to return.
        status: Optional status filter.
        name: Optional case-insensitive name substring filter.

    Returns:
        Sequence[MLModel]: Matching model records ordered by creation date descending.
    """
    q = select(MLModel)
    if status:
        q = q.where(MLModel.status == status)
    if name:
        q = q.where(MLModel.name.ilike(f"%{name}%"))
    q = q.order_by(MLModel.created_at.desc()).offset(skip).limit(limit)
    result = await db.execute(q)
    return result.scalars().all()


async def get_model(db: AsyncSession, model_id: str) -> MLModel:
    """Retrieve a single model by primary key.

    Args:
        db: Active async database session.
        model_id: UUID string of the model.

    Returns:
        MLModel: The requested model.

    Raises:
        HTTPException: 404 if the model does not exist.
    """
    model = await db.get(MLModel, model_id)
    if not model:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Model not found")
    return model


async def update_model(db: AsyncSession, model_id: str, payload: ModelUpdate) -> MLModel:
    """Apply a partial update to an existing model.

    Args:
        db: Active async database session.
        model_id: UUID string of the model to update.
        payload: Fields to update (only non-None values are applied).

    Returns:
        MLModel: Updated model, refreshed from DB.
    """
    model = await get_model(db, model_id)
    for field, value in payload.model_dump(exclude_none=True).items():
        setattr(model, field, value)
    await db.commit()
    await db.refresh(model)
    logger.info("model_updated", model_id=model_id)
    return model


async def promote_model(db: AsyncSession, model_id: str) -> MLModel:
    """Promote a staging model to production, archiving any existing production model.

    Args:
        db: Active async database session.
        model_id: UUID of the model to promote.

    Returns:
        MLModel: The promoted model with status=PRODUCTION.
    """
    model = await get_model(db, model_id)

    # Archive all existing production models with the same name atomically
    result = await db.execute(
        select(MLModel).where(
            MLModel.name == model.name,
            MLModel.status == ModelStatus.PRODUCTION,
            MLModel.id != model_id,
        )
    )
    for m in result.scalars().all():
        m.status = ModelStatus.ARCHIVED

    model.status = ModelStatus.PRODUCTION
    await db.commit()
    await db.refresh(model)
    logger.info("model_promoted_to_production", model_id=model_id, name=model.name)
    return model


async def delete_model(db: AsyncSession, model_id: str) -> None:
    """Hard-delete a model from the registry.

    Args:
        db: Active async database session.
        model_id: UUID of the model to delete.
    """
    model = await get_model(db, model_id)
    await db.delete(model)
    await db.commit()
    logger.info("model_deleted", model_id=model_id)
