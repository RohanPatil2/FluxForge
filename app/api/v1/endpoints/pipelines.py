"""
Pipeline orchestration endpoints — FluxForge MLOps Pipeline.

Wraps the Airflow REST API: triggers DAG runs, polls status, and lists
available DAGs.  All DB interactions use ``AsyncSession``.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query
from fastapi import status as http_status
from sqlalchemy.ext.asyncio import AsyncSession

import app.services.pipeline_service as svc
from app.db.session import get_db
from app.schemas.pipeline import DAGInfo, PipelineResponse, PipelineTrigger

router = APIRouter(prefix="/pipelines", tags=["pipelines"])
DB = Annotated[AsyncSession, Depends(get_db)]


@router.post(
    "/trigger",
    response_model=PipelineResponse,
    status_code=http_status.HTTP_202_ACCEPTED,
    summary="Trigger an Airflow DAG and track the run in FluxForge",
)
async def trigger_pipeline(payload: PipelineTrigger, db: DB) -> PipelineResponse:
    """Submit a DAG run to Airflow and persist a tracking record.

    Args:
        payload: DAG ID, optional runtime conf, caller identifier, and notes.
        db: Injected async DB session.

    Returns:
        PipelineResponse: Newly created pipeline run (status may be QUEUED or RUNNING).
    """
    return await svc.trigger_pipeline(db, payload)


@router.get(
    "",
    response_model=list[PipelineResponse],
    summary="List pipeline run records",
)
async def list_pipeline_runs(
    db: DB,
    dag_id: str | None = Query(None, description="Filter by DAG ID"),
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=200),
) -> list[PipelineResponse]:
    """Return a paginated list of pipeline run records.

    Args:
        db: Injected async DB session.
        dag_id: Optional DAG ID filter.
        skip: Pagination offset.
        limit: Page size.

    Returns:
        list[PipelineResponse]: Matching pipeline run records.
    """
    return await svc.list_pipeline_runs(db, dag_id=dag_id, skip=skip, limit=limit)


@router.get(
    "/dags",
    response_model=list[DAGInfo],
    summary="List all Airflow DAGs available to FluxForge",
)
async def list_dags() -> list[DAGInfo]:
    """Proxy the Airflow DAG list endpoint.  Returns empty list if Airflow is unreachable.

    Returns:
        list[DAGInfo]: DAG summaries from Airflow.
    """
    return await svc.list_available_dags()


@router.get(
    "/{pipeline_id}",
    response_model=PipelineResponse,
    summary="Fetch a pipeline run and sync its status from Airflow",
)
async def get_pipeline_run(pipeline_id: str, db: DB) -> PipelineResponse:
    """Return a pipeline run, refreshing its status from Airflow before responding.

    Args:
        pipeline_id: FluxForge UUID of the pipeline run.
        db: Injected async DB session.

    Returns:
        PipelineResponse: Pipeline run with current Airflow state.
    """
    return await svc.sync_pipeline_status(db, pipeline_id)
