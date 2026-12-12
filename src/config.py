"""Environment-driven settings (Pydantic Settings).

Values come from environment variables (GitHub Actions secrets) or a local `.env` file.
Nothing here has a default secret; storage clients fail fast when a value they need is missing.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # Cloudflare R2 (S3-compatible)
    r2_endpoint_url: str | None = None
    r2_access_key_id: SecretStr | None = None
    r2_secret_access_key: SecretStr | None = None
    r2_bucket: str = "stock-alpha-lake"
    r2_region: str = "auto"

    # Supabase PostgreSQL
    supabase_db_url: SecretStr | None = None
    db_pool_min_size: int = 1
    db_pool_max_size: int = 4


class MissingSettingError(RuntimeError):
    """A setting that a client needs was not provided."""


def require(value: str | SecretStr | None, name: str) -> str:
    if value is None:
        raise MissingSettingError(f"{name} is not set")
    raw = value.get_secret_value() if isinstance(value, SecretStr) else value
    if not raw:
        raise MissingSettingError(f"{name} is empty")
    return raw


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
