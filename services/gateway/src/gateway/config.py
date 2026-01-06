"""Gateway-specific configuration."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from common.config import CommonSettings


class ServerSettings(BaseSettings):
    """Gateway server configuration."""

    host: str = "0.0.0.0"
    port: int = 8888
    debug: bool = False


class GatewaySettings(CommonSettings):
    """Gateway application settings."""

    model_config = SettingsConfigDict(
        env_prefix="JUPYTER_EG_",
        env_nested_delimiter="__",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    server: ServerSettings = Field(default_factory=ServerSettings)
    task_timeout: float = Field(default=30.0, description="Task execution timeout in seconds")


@lru_cache
def get_gateway_settings() -> GatewaySettings:
    """Get cached gateway settings instance."""
    return GatewaySettings()
