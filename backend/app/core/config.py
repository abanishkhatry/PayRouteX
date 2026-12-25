# File responsible for handing backend its settings.

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import AmqpDsn, Field, PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict

# finds the main PayRouteX folder by starting at config.py.
REPO_ROOT = Path(__file__).resolve().parents[3]


class Settings(BaseSettings):
    """Environment-based configuration. Service URLs have no defaults, so a missing one
    stops startup instead of silently pointing at the wrong place."""

    model_config = SettingsConfigDict(env_file=REPO_ROOT / ".env", extra="ignore")
    # In-built Pydantic type checker for Postgres, Redis and RabbitMQ input value
    database_url: PostgresDsn
    redis_url: RedisDsn
    rabbitmq_url: AmqpDsn

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # how many Postgres connections we keep open for reuse.
    database_pool_size: int = Field(default=10, ge=1)
    database_max_overflow: int = Field(default=5, ge=0)
    database_pool_timeout_seconds: float = Field(default=5.0, gt=0)
    health_check_timeout_seconds: float = Field(default=2.0, gt=0)


# @lru_cache means "remember the answer". The first call reads .env;
# later calls get the same object back. So if you edit .env,
# restart the backend to pick up the change.
@lru_cache
def get_settings() -> Settings:
    return Settings()
