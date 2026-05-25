from functools import lru_cache
from typing import List
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    APP_NAME: str = "FluxForge"
    APP_ENV: str = "development"
    DEBUG: bool = False
    SECRET_KEY: str = "change-me-in-production"

    DATABASE_URL: str = "postgresql://fluxforge:fluxforge@postgres:5432/fluxforge"
    REDIS_URL: str = "redis://redis:6379/0"

    AIRFLOW_API_URL: str = "http://airflow-webserver:8080"
    AIRFLOW_API_USER: str = "admin"
    AIRFLOW_API_PASS: str = "admin"

    MODEL_ARTIFACT_PATH: str = "/app/artifacts"

    ALLOWED_ORIGINS: List[str] = ["*"]

    # Connection pool tunables
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20
    DB_POOL_RECYCLE: int = 3600


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
