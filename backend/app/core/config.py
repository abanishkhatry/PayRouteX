# File responsible for handing backend its settings.

from functools import lru_cache
from pathlib import Path
from typing import Literal, Self

from pydantic import AmqpDsn, Field, HttpUrl, PostgresDsn, RedisDsn, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# finds the main PayRouteX folder by starting at config.py.
REPO_ROOT = Path(__file__).resolve().parents[3]


class Settings(BaseSettings):
    """Environment-based configuration. Service URLs have no defaults, so a missing one
    stops startup instead of silently pointing at the wrong place."""

    model_config = SettingsConfigDict(
        env_file=REPO_ROOT / ".env",
        extra="ignore",
        # Otherwise a startup error would print passwords and tokens into the log.
        hide_input_in_errors=True,
    )
    # In-built Pydantic type checker for Postgres, Redis and RabbitMQ input value
    database_url: PostgresDsn
    redis_url: RedisDsn
    rabbitmq_url: AmqpDsn
    processor_a_url: HttpUrl
    processor_b_url: HttpUrl
    processor_c_url: HttpUrl

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # Unlocks the admin endpoints. Without it, they refuse everyone.
    admin_token: SecretStr | None = Field(default=None, min_length=16)

    # how many Postgres connections we keep open for reuse.
    database_pool_size: int = Field(default=10, ge=1)
    database_max_overflow: int = Field(default=5, ge=0)
    database_pool_timeout_seconds: float = Field(default=5.0, gt=0)
    health_check_timeout_seconds: float = Field(default=2.0, gt=0)

    # How long we wait for a processor: to connect, and for the whole exchange.
    processor_connect_timeout_seconds: float = Field(default=1.0, gt=0)
    processor_total_timeout_seconds: float = Field(default=3.0, gt=0)

    # How many processors may be asked for one payment.
    max_payment_attempts: int = Field(default=3, ge=1)

    # How long an attempt may go without a result before we assume its backend crashed.
    attempt_lease_seconds: float = Field(default=30, gt=0)

    # When finding out what happened to an unclear payment, we may send the charge again, or try
    # another processor, only this long after the original attempt. Nobody wants to be charged for
    # yesterday's coffee.
    late_charge_limit_seconds: float = Field(default=600, ge=0)
    # While there is no answer: ReconciliationRules in services/reconciliation.py explains these.
    reconciliation_first_wait_seconds: float = Field(default=30, gt=0)
    reconciliation_longest_wait_seconds: float = Field(default=900, gt=0)
    reconciliation_max_checks: int = Field(default=9, ge=1)

    # How often the publisher looks for messages to send, and how long it waits for RabbitMQ.
    outbox_poll_seconds: float = Field(default=1, gt=0)
    broker_timeout_seconds: float = Field(default=5, gt=0)
    # How often the sweeper looks for forgotten work, and how long something may lie still first.
    sweep_seconds: float = Field(default=10, gt=0)
    recovery_grace_seconds: float = Field(default=30, gt=0)
    # How many messages one worker handles at the same time.
    worker_messages_at_once: int = Field(default=10, ge=1)

    # Circuit breakers: BreakerRules in services/circuit_breaker.py explains each one.
    breaker_window_seconds: float = Field(default=30, gt=0)
    breaker_min_failures: int = Field(default=5, ge=1)
    breaker_failure_rate: float = Field(default=0.5, gt=0, le=1)
    breaker_open_seconds: float = Field(default=30, gt=0)
    breaker_test_payments: int = Field(default=3, ge=1)

    @model_validator(mode="after")
    def _lease_outlasts_the_call(self) -> Self:
        # A worker makes two calls: it looks the charge up, and may send it again.
        if self.attempt_lease_seconds < 3 * self.processor_total_timeout_seconds:
            raise ValueError(
                "ATTEMPT_LEASE_SECONDS must be at least 3 times PROCESSOR_TOTAL_TIMEOUT_SECONDS,"
                " or normal calls would look like crashes"
            )
        return self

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
