"""
Experiment tracking endpoints — FluxForge MLOps Pipeline.

All endpoints are fully async.  The metrics log endpoint (POST
``/{id}/metrics``) is intentionally NOT cached because it accepts writes.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query
from fastapi import status as http_status
from sqlalchemy.ext.asyncio import AsyncSession

import app.services.experiment_service as svc
from app.db.models.experiment import ExperimentStatus
from app.db.session import get_db
from app.schemas.experiment import (
    ExperimentCreate,
    ExperimentResponse,
    ExperimentUpdate,
    MetricsLog,
)

router = APIRouter(prefix="/experiments", tags=["experiments"])
DB = Annotated[AsyncSession, Depends(get_db)]


@router.post(
    "",
    response_model=ExperimentResponse,
    status_code=http_status.HTTP_201_CREATED,
    summary="Create a new experiment run",
)
async def create_experiment(payload: ExperimentCreate, db: DB) -> ExperimentResponse:
    """Start a new experiment.

    Args:
        payload: Name, description, parameters, and optional tags.
        db: Injected async DB session.

    Returns:
        ExperimentResponse: Created experiment with status=running.
    """
    return await svc.create_experiment(db, payload)


@router.get(
    "",
    response_model=list[ExperimentResponse],
    summary="List experiments with optional status filter",
)
async def list_experiments(
    db: DB,
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
    status: ExperimentStatus | None = None,
) -> list[ExperimentResponse]:
    """Return a paginated list of experiments.

    Args:
        db: Injected async DB session.
        skip: Pagination offset.
        limit: Page size.
        status: Optional status filter.

    Returns:
        list[ExperimentResponse]: Matching experiment records.
    """
    return await svc.list_experiments(db, skip=skip, limit=limit, status=status)


@router.get(
    "/{experiment_id}",
    response_model=ExperimentResponse,
    summary="Retrieve a single experiment",
)
async def get_experiment(experiment_id: str, db: DB) -> ExperimentResponse:
    """Fetch a single experiment by UUID.

    Args:
        experiment_id: UUID of the experiment.
        db: Injected async DB session.

    Returns:
        ExperimentResponse: The requested experiment.

    Raises:
        HTTPException: 404 if not found.
    """
    return await svc.get_experiment(db, experiment_id)


@router.patch(
    "/{experiment_id}",
    response_model=ExperimentResponse,
    summary="Partially update experiment metadata",
)
async def update_experiment(
    experiment_id: str, payload: ExperimentUpdate, db: DB
) -> ExperimentResponse:
    """Apply a partial update to an experiment.

    Args:
        experiment_id: UUID of the experiment to update.
        payload: Fields to update.
        db: Injected async DB session.

    Returns:
        ExperimentResponse: Updated experiment.
    """
    return await svc.update_experiment(db, experiment_id, payload)


@router.post(
    "/{experiment_id}/metrics",
    response_model=ExperimentResponse,
    summary="Append or overwrite metrics for an experiment",
)
async def log_metrics(
    experiment_id: str, payload: MetricsLog, db: DB
) -> ExperimentResponse:
    """Merge new metrics into the experiment's metrics dict.

    Args:
        experiment_id: UUID of the target experiment.
        payload: Key-value metric pairs to merge in.
        db: Injected async DB session.

    Returns:
        ExperimentResponse: Experiment with updated metrics.
    """
    return await svc.log_metrics(db, experiment_id, payload)


@router.post(
    "/{experiment_id}/complete",
    response_model=ExperimentResponse,
    summary="Mark an experiment as completed",
)
async def complete_experiment(experiment_id: str, db: DB) -> ExperimentResponse:
    """Transition the experiment to status=completed and set end_time.

    Args:
        experiment_id: UUID of the experiment.
        db: Injected async DB session.

    Returns:
        ExperimentResponse: Finished experiment.
    """
    return await svc.finish_experiment(db, experiment_id, ExperimentStatus.COMPLETED)


@router.post(
    "/{experiment_id}/fail",
    response_model=ExperimentResponse,
    summary="Mark an experiment as failed",
)
async def fail_experiment(experiment_id: str, db: DB) -> ExperimentResponse:
    """Transition the experiment to status=failed and set end_time.

    Args:
        experiment_id: UUID of the experiment.
        db: Injected async DB session.

    Returns:
        ExperimentResponse: Failed experiment.
    """
    return await svc.finish_experiment(db, experiment_id, ExperimentStatus.FAILED)
