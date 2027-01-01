"""Gives the integration tests their own database, so they never touch your local data."""

from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import Engine, create_engine, make_url, text
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.domain.routing import RoutingPolicy
from app.main import create_app
from app.services.circuit_breaker import CircuitBreakers
from app.services.processor_metrics import ProcessorMetrics
from tests.integration.helpers import (
    ADMIN,
    PretendProcessors,
    private_breakers,
    private_metrics,
    set_routing_policy,
)

TEST_DATABASE = "payroutex_test"


@pytest.fixture(scope="session")
def alembic_config() -> Config:
    return Config(Path(__file__).parents[2] / "alembic.ini")


@pytest.fixture(scope="session", autouse=True)
def database_engine(alembic_config: Config) -> Iterator[Engine]:
    """Recreate the test database, point the app's settings at it and apply every migration."""
    main_url = make_url(str(get_settings().database_url))
    test_url = main_url.set(database=TEST_DATABASE)

    # CREATE and DROP DATABASE cannot run inside a transaction, hence AUTOCOMMIT.
    main_engine = create_engine(main_url, isolation_level="AUTOCOMMIT")
    with main_engine.connect() as connection:
        connection.execute(text(f"DROP DATABASE IF EXISTS {TEST_DATABASE} WITH (FORCE)"))
        connection.execute(text(f"CREATE DATABASE {TEST_DATABASE}"))
    main_engine.dispose()

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DATABASE_URL", test_url.render_as_string(hide_password=False))
        patch.setenv("ADMIN_TOKEN", ADMIN["X-Admin-Token"])
        get_settings.cache_clear()
        command.upgrade(alembic_config, "head")
        engine = create_engine(test_url)
        yield engine
        engine.dispose()
    get_settings.cache_clear()


@pytest.fixture
def processors() -> PretendProcessors:
    return PretendProcessors()


@pytest.fixture
def routing_policy() -> RoutingPolicy:
    """The policy "client" starts with. A test can choose another with
    @pytest.mark.parametrize("routing_policy", [...])."""
    return RoutingPolicy.ROUND_ROBIN


@pytest.fixture
async def metrics() -> AsyncIterator[ProcessorMetrics]:
    async with private_metrics() as metrics:
        yield metrics


@pytest.fixture
async def breakers() -> AsyncIterator[CircuitBreakers]:
    async with private_breakers() as breakers:
        yield breakers


@pytest.fixture
async def app(
    processors: PretendProcessors,
    routing_policy: RoutingPolicy,
    metrics: ProcessorMetrics,
    breakers: CircuitBreakers,
    database_engine: Engine,
) -> AsyncIterator[FastAPI]:
    """The real app, with the test database and pretend processors."""
    set_routing_policy(database_engine, routing_policy)
    app = create_app()
    async with app.router.lifespan_context(app):
        app.state.processors = processors
        app.state.processor_metrics = metrics
        app.state.breakers = breakers
        yield app


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as client:
        yield client


@pytest.fixture
def session(database_engine: Engine) -> Iterator[Session]:
    """Nothing is committed, so every test leaves the database as it found it."""
    with Session(database_engine) as session:
        yield session
