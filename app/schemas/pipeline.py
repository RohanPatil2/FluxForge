from datetime import datetime
from typing import Any
from pydantic import BaseModel, Field
from app.db.models.pipeline import PipelineStatus


class PipelineTrigger(BaseModel):
    dag_id: str = Field(..., description="Airflow DAG ID to trigger")
    conf: dict[str, Any] | None = Field(None, description="Runtime configuration passed to the DAG")
    triggered_by: str | None = Field(None, description="Identifier of the caller")
    notes: str | None = None


class PipelineResponse(BaseModel):
    model_config = {"from_attributes": True}

    id: str
    dag_id: str
    run_id: str | None
    status: PipelineStatus
    conf: dict[str, Any] | None
    triggered_by: str | None
    notes: str | None
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime
    updated_at: datetime


class DAGInfo(BaseModel):
    dag_id: str
    is_active: bool
    is_paused: bool
    description: str | None
    tags: list[str]
