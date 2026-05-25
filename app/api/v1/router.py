from fastapi import APIRouter
from app.api.v1.endpoints import health, models, experiments, pipelines

api_router = APIRouter()

api_router.include_router(health.router)
api_router.include_router(models.router)
api_router.include_router(experiments.router)
api_router.include_router(pipelines.router)
