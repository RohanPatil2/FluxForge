from datetime import datetime
from typing import Any
from pydantic import BaseModel, Field
from app.db.models.model_registry import ModelStatus


class ModelCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    version: str = Field(..., min_length=1, max_length=50)
    framework: str = Field(..., min_length=1, max_length=100)
    description: str | None = None
    artifact_path: str | None = None
    metrics: dict[str, Any] | None = None
    parameters: dict[str, Any] | None = None
    tags: dict[str, str] | None = None
    experiment_id: str | None = None


class ModelUpdate(BaseModel):
    status: ModelStatus | None = None
    description: str | None = None
    artifact_path: str | None = None
    metrics: dict[str, Any] | None = None
    parameters: dict[str, Any] | None = None
    tags: dict[str, str] | None = None


class ModelResponse(BaseModel):
    model_config = {"from_attributes": True}

    id: str
    name: str
    version: str
    status: ModelStatus
    framework: str
    description: str | None
    artifact_path: str | None
    metrics: dict[str, Any] | None
    parameters: dict[str, Any] | None
    tags: dict[str, str] | None
    experiment_id: str | None
    created_at: datetime
    updated_at: datetime
