# File responsible for handing backend its settings.

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import AmqpDsn, Field, HttpUrl, PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.domain.routing import RoutingPolicy, RoutingWeights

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
    processor_a_url: HttpUrl
    processor_b_url: HttpUrl
    processor_c_url: HttpUrl

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # How to choose between the processors that can take a payment.
    routing_policy: RoutingPolicy = RoutingPolicy.ROUND_ROBIN
    # How much each thing matters in the WEIGHTED policy.
    routing_weight_success: float = Field(default=0.4, ge=0)
    routing_weight_approval: float = Field(default=0.2, ge=0)
    routing_weight_latency: float = Field(default=0.2, ge=0)
    routing_weight_cost: float = Field(default=0.1, ge=0)
    routing_weight_load: float = Field(default=0.1, ge=0)

    # how many Postgres connections we keep open for reuse.
    database_pool_size: int = Field(default=10, ge=1)
    database_max_overflow: int = Field(default=5, ge=0)
    database_pool_timeout_seconds: float = Field(default=5.0, gt=0)
    health_check_timeout_seconds: float = Field(default=2.0, gt=0)

    # How long we wait for a processor: to connect, and for the whole exchange.
    processor_connect_timeout_seconds: float = Field(default=1.0, gt=0)
    processor_total_timeout_seconds: float = Field(default=3.0, gt=0)

    @property
    def routing_weights(self) -> RoutingWeights:
        return RoutingWeights(
            success=self.routing_weight_success,
            approval=self.routing_weight_approval,
            latency=self.routing_weight_latency,
            cost=self.routing_weight_cost,
            load=self.routing_weight_load,
        )

    @property
    def processor_urls(self) -> dict[str, str]:
        """Addresses by processor ID, matching the IDs in the processors table."""
        return {
            "a": str(self.processor_a_url).rstrip("/"),
            "b": str(self.processor_b_url).rstrip("/"),
            "c": str(self.processor_c_url).rstrip("/"),
        }


# @lru_cache means "remember the answer". The first call reads .env;
# later calls get the same object back. So if you edit .env,
# restart the backend to pick up the change.
@lru_cache
def get_settings() -> Settings:
    return Settings()
