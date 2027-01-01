"""Creates what both the API and the background workers need, and closes it afterwards."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import uuid4

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.database import create_engine
from app.domain.routing import PaymentRouter
from app.processors.adapter import HttpProcessorAdapter
from app.services.circuit_breaker import BreakerRules, CircuitBreakers
from app.services.execution import PaymentTools
from app.services.leases import LeaseTerms
from app.services.processor_metrics import ProcessorMetrics


@dataclass(frozen=True)
class Resources:
    engine: AsyncEngine
    # Makes a new session for each request or message.
    sessions: async_sessionmaker[AsyncSession]
    redis: Redis
    tools: PaymentTools


@asynccontextmanager
async def open_resources(settings: Settings, name: str) -> AsyncIterator[Resources]:
    """ "name" says what kind of program this is. Leases show it."""
    engine = create_engine(settings)
    redis = Redis.from_url(str(settings.redis_url))
    processors = HttpProcessorAdapter(
        settings.processor_urls,
        connect_timeout_seconds=settings.processor_connect_timeout_seconds,
        total_timeout_seconds=settings.processor_total_timeout_seconds,
    )
    breaker_rules = BreakerRules(
        window_seconds=settings.breaker_window_seconds,
        min_failures=settings.breaker_min_failures,
        failure_rate=settings.breaker_failure_rate,
        open_seconds=settings.breaker_open_seconds,
        test_payments=settings.breaker_test_payments,
        # Both are about how long to wait before assuming that a program crashed.
        max_test_seconds=settings.attempt_lease_seconds,
    )
    try:
        yield Resources(
            engine=engine,
            sessions=async_sessionmaker(engine, expire_on_commit=False),
            redis=redis,
            tools=PaymentTools(
                processors=processors,
                payment_router=PaymentRouter(),
                metrics=ProcessorMetrics(redis),
                breakers=CircuitBreakers(redis, breaker_rules),
                # A new name at every start, so a restarted program is not mistaken for the old.
                lease=LeaseTerms(
                    owner=f"{name}-{uuid4().hex[:8]}", seconds=settings.attempt_lease_seconds
                ),
                max_attempts=settings.max_payment_attempts,
            ),
        )
    finally:
        await processors.aclose()
        await redis.aclose()
        await engine.dispose()
