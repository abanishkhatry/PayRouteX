from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api import admin, catalog, health, orders, payments
from app.core.config import Settings, get_settings
from app.core.correlation import CorrelationMiddleware
from app.core.health import postgres_check, rabbitmq_check, redis_check
from app.core.logging import configure_logging
from app.startup import open_resources


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    async with open_resources(settings, "backend") as resources:
        # See get_session in core/database.py, and api/dependencies.py for the rest.
        app.state.sessions = resources.sessions
        app.state.processors = resources.tools.processors
        app.state.processor_metrics = resources.tools.metrics
        app.state.breakers = resources.tools.breakers
        app.state.lease_terms = resources.tools.lease
        app.state.payment_router = resources.tools.payment_router
        app.state.health_checks = {
            "postgres": postgres_check(resources.engine),
            "redis": redis_check(resources.redis),
            "rabbitmq": rabbitmq_check(str(settings.rabbitmq_url)),
        }
        yield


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
