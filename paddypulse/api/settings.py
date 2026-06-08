"""API configuration via pydantic-settings.

All env-var sourced. Production deploys inject via Kubernetes secrets;
local dev reads from ``.env``.
"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = Field(
        ...,
        alias="DATABASE_URL",
        description="Async postgres URL (postgresql+asyncpg://...)",
    )
    log_level: str = Field("INFO", alias="LOG_LEVEL")
    api_host: str = Field("0.0.0.0", alias="API_HOST")
    api_port: int = Field(8080, alias="API_PORT")
