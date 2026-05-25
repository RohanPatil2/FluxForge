"""
Experiment tracking service — FluxForge MLOps Pipeline.

Manages the full experiment lifecycle: create → log metrics → finish.
All functions are ``async`` and accept an ``AsyncSession``.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Sequence

import structlog
from fastapi import HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm.attributes import flag_modified

from app.db.models.experiment import Experiment, ExperimentStatus
from app.schemas.experiment import ExperimentCreate, ExperimentUpdate, MetricsLog

logger = structlog.get_logger(__name__)


async def create_experiment(db: AsyncSession, payload: ExperimentCreate) -> Experiment:
    """Create a new experiment and mark it as RUNNING.

    Args:
        db: Active async database session.
        payload: Validated experiment creation payload.

    Returns:
        Experiment: Newly created experiment with ``start_time`` set to UTC now.
    """
    exp = Experiment(
        **payload.model_dump(),
        start_time=datetime.now(timezone.utc),
        status=ExperimentStatus.RUNNING,
    )
    db.add(exp)
    await db.commit()
    await db.refresh(exp)
    logger.info("experiment_created", experiment_id=exp.id, name=exp.name)
    return exp


async def list_experiments(
    db: AsyncSession,
    skip: int = 0,
    limit: int = 50,
    status: ExperimentStatus | None = None,
) -> Sequence[Experiment]:
    """Return a paginated list of experiments.

    Args:
        db: Active async database session.
        skip: Pagination offset.
        limit: Maximum rows to return.
        status: Optional status filter.

    Returns:
        Sequence[Experiment]: Matching experiments ordered by creation date descending.
    """
    q = select(Experiment)
    if status:
        q = q.where(Experiment.status == status)
    q = q.order_by(Experiment.created_at.desc()).offset(skip).limit(limit)
    result = await db.execute(q)
    return result.scalars().all()


async def get_experiment(db: AsyncSession, experiment_id: str) -> Experiment:
    """Retrieve a single experiment by primary key.

    Args:
        db: Active async database session.
        experiment_id: UUID string of the experiment.

    Returns:
        Experiment: The requested experiment.

    Raises:
        HTTPException: 404 if the experiment does not exist.
    """
    exp = await db.get(Experiment, experiment_id)
    if not exp:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Experiment not found"
        )
    return exp


async def update_experiment(
    db: AsyncSession, experiment_id: str, payload: ExperimentUpdate
) -> Experiment:
    """Apply a partial update to an experiment.

    Args:
        db: Active async database session.
        experiment_id: UUID of the experiment to update.
        payload: Fields to update.

    Returns:
        Experiment: Updated experiment, refreshed from DB.
    """
    exp = await get_experiment(db, experiment_id)
    for field, value in payload.model_dump(exclude_none=True).items():
        setattr(exp, field, value)
    await db.commit()
    await db.refresh(exp)
    return exp


async def log_metrics(
    db: AsyncSession, experiment_id: str, payload: MetricsLog
) -> Experiment:
    """Merge new metrics into the experiment's existing metrics dict.

    Existing keys are overwritten; new keys are added.  A fresh dict is
    always assigned (rather than mutating the existing one) so SQLAlchemy
    detects the JSON column as dirty and flushes the update.

    Args:
        db: Active async database session.
        experiment_id: UUID of the target experiment.
        payload: Key-value metric pairs to merge in.

    Returns:
        Experiment: Updated experiment, refreshed from DB.
    """
    exp = await get_experiment(db, experiment_id)
    exp.metrics = {**(exp.metrics or {}), **payload.metrics}
    flag_modified(exp, "metrics")  # force SQLAlchemy dirty-detection on JSON col
    await db.commit()
    await db.refresh(exp)
    logger.info(
        "metrics_logged",
        experiment_id=experiment_id,
        keys=list(payload.metrics.keys()),
    )
    return exp


async def finish_experiment(
    db: AsyncSession, experiment_id: str, final_status: ExperimentStatus
) -> Experiment:
    """Mark an experiment as completed or failed and record the end time.

    Args:
        db: Active async database session.
        experiment_id: UUID of the experiment to finish.
        final_status: Target status (COMPLETED or FAILED).

    Returns:
        Experiment: Finished experiment, refreshed from DB.
    """
    exp = await get_experiment(db, experiment_id)
    exp.status = final_status
    exp.end_time = datetime.now(timezone.utc)
    await db.commit()
    await db.refresh(exp)
    logger.info(
        "experiment_finished", experiment_id=experiment_id, status=final_status
    )
    return exp
