import asyncio
from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from app.core.config import Settings
from app.main import create_app


async def up() -> None:
    return None


async def down() -> None:
    raise ConnectionError("password=secret")


async def hang() -> None:
    await asyncio.sleep(60)


@pytest.fixture
def app() -> FastAPI:
    app = create_app(
        Settings.model_validate(
            {
                "database_url": "postgresql+psycopg://u:p@unused/db",
                "redis_url": "redis://unused",
                "rabbitmq_url": "amqp://unused",
                "processor_a_url": "http://unused",
                "processor_b_url": "http://unused",
                "processor_c_url": "http://unused",
                "health_check_timeout_seconds": 0.05,
            }
        )
    )
    app.state.health_checks = {"postgres": up, "redis": up, "rabbitmq": up}
    return app


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as client:
        yield client


async def test_live_ignores_dependencies(app: FastAPI, client: AsyncClient) -> None:
    app.state.health_checks = {"postgres": down, "redis": down, "rabbitmq": down}
    response = await client.get("/health/live")
    assert (response.status_code, response.json()) == (200, {"status": "ok"})


async def test_ready_when_everything_is_up(client: AsyncClient) -> None:
    response = await client.get("/health/ready")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


@pytest.mark.parametrize("name", ["redis", "rabbitmq"])
async def test_optional_dependency_down_is_degraded(
    app: FastAPI, client: AsyncClient, name: str
) -> None:
    app.state.health_checks[name] = down
    response = await client.get("/health/ready")
    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    assert response.json()["dependencies"][name] == "down"


@pytest.mark.parametrize("failure", [down, hang])
async def test_postgres_down_or_hanging_is_unavailable(
    app: FastAPI, client: AsyncClient, failure: object
) -> None:
    app.state.health_checks["postgres"] = failure
    response = await client.get("/health/ready")
    assert response.status_code == 503
    assert response.json()["status"] == "unavailable"
    assert "secret" not in response.text


async def test_correlation_id_is_echoed_or_replaced(client: AsyncClient) -> None:
    kept = await client.get("/health/live", headers={"X-Correlation-ID": "abc-123"})
    assert kept.headers["X-Correlation-ID"] == "abc-123"

    replaced = await client.get("/health/live", headers={"X-Correlation-ID": "bad id {}"})
    assert replaced.headers["X-Correlation-ID"] not in ("", "bad id {}")
