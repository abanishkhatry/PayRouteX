"""Runs against the real services named in the environment or .env."""

import pytest
from httpx import AsyncClient

pytestmark = pytest.mark.integration


async def test_ready_with_real_services(client: AsyncClient) -> None:
    response = await client.get("/health/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "dependencies": {"postgres": "up", "redis": "up", "rabbitmq": "up"},
    }
