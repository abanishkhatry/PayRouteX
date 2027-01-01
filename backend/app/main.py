from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.api import admin, catalog, health, orders, payments
from app.core.config import Settings, get_settings
from app.core.correlation import CorrelationMiddleware
from app.core.database import create_engine
from app.core.health import postgres_check, rabbitmq_check, redis_check
from app.core.logging import configure_logging
from app.domain.routing import PaymentRouter
from app.processors.adapter import HttpProcessorAdapter
from app.services.circuit_breaker import BreakerRules, CircuitBreakers
from app.services.leases import LeaseTerms
from app.services.processor_metrics import ProcessorMetrics


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    engine = create_engine(settings)
    # Makes a new session for each request; see get_session in core/database.py.
    app.state.sessions = async_sessionmaker(engine, expire_on_commit=False)
    redis = Redis.from_url(str(settings.redis_url))
    processors = HttpProcessorAdapter(
        settings.processor_urls,
        connect_timeout_seconds=settings.processor_connect_timeout_seconds,
        total_timeout_seconds=settings.processor_total_timeout_seconds,
    )
    app.state.processors = processors
    app.state.processor_metrics = ProcessorMetrics(redis)
    app.state.breakers = CircuitBreakers(
        redis,
        BreakerRules(
            window_seconds=settings.breaker_window_seconds,
            min_failures=settings.breaker_min_failures,
            failure_rate=settings.breaker_failure_rate,
            open_seconds=settings.breaker_open_seconds,
            test_payments=settings.breaker_test_payments,
            # Both are about how long to wait before assuming that a backend crashed.
            max_test_seconds=settings.attempt_lease_seconds,
        ),
    )
    # A new name at every start, so a restarted backend is not mistaken for the old one.
    app.state.lease_terms = LeaseTerms(
        owner=f"backend-{uuid4().hex[:8]}", seconds=settings.attempt_lease_seconds
    )
    app.state.payment_router = PaymentRouter()
    app.state.health_checks = {
        "postgres": postgres_check(engine),
        "redis": redis_check(redis),
        "rabbitmq": rabbitmq_check(str(settings.rabbitmq_url)),
    }
    try:
        yield
    finally:
        await processors.aclose()
        await redis.aclose()
        await engine.dispose()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)
    app = FastAPI(title="PayRouteX", version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.add_middleware(CorrelationMiddleware)
    app.include_router(health.router)
    app.include_router(catalog.router)
    app.include_router(orders.router)
    app.include_router(payments.router)
    app.include_router(admin.router)
    return app
