"""Worker-specific configuration."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from common.config import CommonSettings


class WorkerSettings(CommonSettings):
    """Worker application settings."""

    model_config = SettingsConfigDict(
        env_prefix="JUPYTER_EG_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    worker_id: str = Field(default="worker-1", description="Unique worker identifier")
    task_poll_timeout: float = Field(default=5.0, description="Task queue poll timeout in seconds")
    max_concurrent_kernels: int = Field(default=10, description="Max kernels per worker")


@lru_cache
def get_worker_settings() -> WorkerSettings:
    """Get cached worker settings instance."""
    return WorkerSettings()
