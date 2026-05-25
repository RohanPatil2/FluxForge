from datetime import datetime
from typing import Any
from pydantic import BaseModel, Field
from app.db.models.experiment import ExperimentStatus


class ExperimentCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    description: str | None = None
    params: dict[str, Any] | None = None
    tags: dict[str, str] | None = None


class ExperimentUpdate(BaseModel):
    status: ExperimentStatus | None = None
    metrics: dict[str, Any] | None = None
    params: dict[str, Any] | None = None
    tags: dict[str, str] | None = None
    end_time: datetime | None = None
    pipeline_run_id: str | None = None


class MetricsLog(BaseModel):
    metrics: dict[str, float] = Field(..., description="Key-value metric pairs to merge in")


class ExperimentResponse(BaseModel):
    model_config = {"from_attributes": True}

    id: str
    name: str
    status: ExperimentStatus
    description: str | None
    params: dict[str, Any] | None
    metrics: dict[str, Any] | None
    tags: dict[str, str] | None
    start_time: datetime | None
    end_time: datetime | None
    pipeline_run_id: str | None
    created_at: datetime
    updated_at: datetime
