"""Shared configuration using pydantic-settings."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class DatabaseSettings(BaseSettings):
    """Database configuration."""

    url: PostgresDsn = Field(
        default="postgresql+asyncpg://postgres:postgres@postgres:5432/jupyter_eg",
        description="PostgreSQL connection URL",
    )
    pool_size: int = Field(default=5, description="Connection pool size")
    max_overflow: int = Field(default=10, description="Max overflow connections")


class RedisSettings(BaseSettings):
    """Redis configuration."""

    url: RedisDsn = Field(
        default="redis://redis:6379/0",
        description="Redis connection URL",
    )


class KernelResourceSettings(BaseSettings):
    """Kernel resource limits configuration."""

    cpu_limit: float = Field(default=1.0, description="CPU limit in cores")
    memory_limit: str = Field(default="512m", description="Memory limit (e.g., '512m', '1g')")
    pids_limit: int = Field(default=100, description="Maximum number of PIDs")


class KernelSettings(BaseSettings):
    """Kernel configuration."""

    image: str = Field(default="jupyter-kernel:latest", description="Docker image for kernel")
    idle_timeout_seconds: int = Field(
        default=1800, description="Idle timeout in seconds (default 30 minutes)"
    )
    resources: KernelResourceSettings = Field(default_factory=KernelResourceSettings)
    workspace_base_path: str = Field(
        default="/data/workspaces", description="Base path for kernel workspaces"
    )


class CommonSettings(BaseSettings):
    """Common settings shared by all applications."""

    model_config = SettingsConfigDict(
        env_prefix="JUPYTER_EG_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: Literal["development", "production", "test"] = "development"
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    kernel: KernelSettings = Field(default_factory=KernelSettings)


@lru_cache
def get_common_settings() -> CommonSettings:
    """Get cached common settings instance."""
    return CommonSettings()
