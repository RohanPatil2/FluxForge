"""
Pipeline orchestration service — FluxForge MLOps Pipeline.

Triggers Airflow DAG runs via the Airflow REST API and tracks each run
in the FluxForge pipeline_runs table.  All public functions are ``async``.

Resiliency:
    HTTP calls to Airflow are wrapped with ``tenacity`` exponential-backoff
    retries so transient network blips during Docker Compose startup or
    scheduler restarts do not surface as user-visible errors.
"""

from __future__ import annotations

from typing import Sequence

import structlog
from fastapi import HTTPException, status
from httpx import AsyncClient, BasicAuth, HTTPStatusError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from tenacity import retry, stop_after_attempt, wait_exponential

from app.core.config import settings
from app.db.models.pipeline import PipelineRun, PipelineStatus
from app.schemas.pipeline import DAGInfo, PipelineTrigger

logger = structlog.get_logger(__name__)


def _airflow_auth() -> BasicAuth:
    """Return Airflow basic-auth credentials from settings.

    Returns:
        BasicAuth: httpx ``BasicAuth`` instance.
    """
    return BasicAuth(settings.AIRFLOW_API_USER, settings.AIRFLOW_API_PASS)


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    reraise=True,
)
async def _airflow_post(path: str, json: dict) -> dict:
    """POST to the Airflow REST API with automatic retry on transient failures.

    Args:
        path: API path relative to the Airflow base URL.
        json: Request body.

    Returns:
        dict: Parsed JSON response body.

    Raises:
        HTTPStatusError: On non-2xx responses after all retries exhausted.
    """
    async with AsyncClient(
        base_url=settings.AIRFLOW_API_URL,
        auth=_airflow_auth(),
        timeout=15,
    ) as client:
        resp = await client.post(path, json=json)
        resp.raise_for_status()
        return resp.json()


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    reraise=True,
)
async def _airflow_get(path: str) -> dict:
    """GET from the Airflow REST API with automatic retry.

    Args:
        path: API path relative to the Airflow base URL.

    Returns:
        dict: Parsed JSON response body.
    """
    async with AsyncClient(
        base_url=settings.AIRFLOW_API_URL,
        auth=_airflow_auth(),
        timeout=15,
    ) as client:
        resp = await client.get(path)
        resp.raise_for_status()
        return resp.json()


async def trigger_pipeline(db: AsyncSession, payload: PipelineTrigger) -> PipelineRun:
    """Trigger an Airflow DAG run and record it in the FluxForge registry.

    The DB row is written *before* the Airflow call so there is always a
    traceable record even if the trigger HTTP call fails.

    Args:
        db: Active async database session.
        payload: DAG ID, optional runtime conf, and metadata.

    Returns:
        PipelineRun: Persisted run record.
    """
    run = PipelineRun(
        dag_id=payload.dag_id,
        conf=payload.conf,
        triggered_by=payload.triggered_by,
        notes=payload.notes,
        status=PipelineStatus.QUEUED,
    )
    db.add(run)
    await db.commit()
    await db.refresh(run)

    try:
        result = await _airflow_post(
            f"/api/v1/dags/{payload.dag_id}/dagRuns",
            json={"conf": payload.conf or {}},
        )
        run.run_id = result.get("dag_run_id")
        run.status = PipelineStatus.RUNNING
        await db.commit()
        await db.refresh(run)
        logger.info("pipeline_triggered", dag_id=payload.dag_id, run_id=run.run_id)
    except HTTPStatusError as exc:
        run.status = PipelineStatus.FAILED
        run.notes = f"Airflow trigger failed: HTTP {exc.response.status_code}"
        await db.commit()
        logger.error("pipeline_trigger_failed", dag_id=payload.dag_id, error=str(exc))
    except Exception as exc:
        run.status = PipelineStatus.FAILED
        run.notes = f"Airflow unreachable: {exc}"
        await db.commit()
        logger.error("pipeline_trigger_unreachable", dag_id=payload.dag_id, error=str(exc))

    return run


async def sync_pipeline_status(db: AsyncSession, pipeline_id: str) -> PipelineRun:
    """Fetch the latest Airflow state and sync it into the FluxForge record.

    Args:
        db: Active async database session.
        pipeline_id: FluxForge UUID of the pipeline run.

    Returns:
        PipelineRun: Run record with status synced from Airflow.
    """
    run = await db.get(PipelineRun, pipeline_id)
    if not run:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Pipeline run not found"
        )

    # Skip sync for terminal states or runs without an Airflow run_id
    if not run.run_id or run.status in (PipelineStatus.SUCCESS, PipelineStatus.FAILED):
        return run

    _AIRFLOW_STATE_MAP: dict[str, PipelineStatus] = {
        "success": PipelineStatus.SUCCESS,
        "failed": PipelineStatus.FAILED,
        "running": PipelineStatus.RUNNING,
        "queued": PipelineStatus.QUEUED,
    }

    try:
        data = await _airflow_get(
            f"/api/v1/dags/{run.dag_id}/dagRuns/{run.run_id}"
        )
        airflow_state = data.get("state", "")
        new_status = _AIRFLOW_STATE_MAP.get(airflow_state, run.status)
        if new_status != run.status:
            run.status = new_status
            await db.commit()
            await db.refresh(run)
    except Exception as exc:
        logger.warning(
            "pipeline_sync_failed", pipeline_id=pipeline_id, error=str(exc)
        )

    return run


async def list_pipeline_runs(
    db: AsyncSession,
    dag_id: str | None = None,
    skip: int = 0,
    limit: int = 50,
) -> Sequence[PipelineRun]:
    """Return a paginated list of pipeline run records.

    Args:
        db: Active async database session.
        dag_id: Optional filter by DAG ID.
        skip: Pagination offset.
        limit: Maximum rows to return.

    Returns:
        Sequence[PipelineRun]: Matching records ordered by creation date descending.
    """
    q = select(PipelineRun)
    if dag_id:
        q = q.where(PipelineRun.dag_id == dag_id)
    q = q.order_by(PipelineRun.created_at.desc()).offset(skip).limit(limit)
    result = await db.execute(q)
    return result.scalars().all()


async def list_available_dags() -> list[DAGInfo]:
    """Return metadata for all Airflow DAGs visible to FluxForge.

    Returns an empty list instead of raising if Airflow is unreachable,
    so the endpoint degrades gracefully during restarts.

    Returns:
        list[DAGInfo]: DAG summaries from the Airflow REST API.
    """
    try:
        data = await _airflow_get("/api/v1/dags")
        return [
            DAGInfo(
                dag_id=d["dag_id"],
                is_active=d.get("is_active", True),
                is_paused=d.get("is_paused", False),
                description=d.get("description"),
                tags=[t["name"] for t in d.get("tags", [])],
            )
            for d in data.get("dags", [])
        ]
    except Exception as exc:
        logger.warning("dag_list_failed", error=str(exc))
        return []
