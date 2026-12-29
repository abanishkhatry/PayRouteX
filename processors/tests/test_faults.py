"""Uses a real server on a real port, because a dropped connection cannot be faked in memory."""

import asyncio
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from httpx import AsyncClient, ReadTimeout, RemoteProtocolError
from pydantic import SecretStr

from app.config import Settings
from app.main import create_app
from tests.helpers import ADMIN_TOKEN, CHARGE, count_charges

ADMIN = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.fixture
def ledger_path(tmp_path: Path) -> Path:
    return tmp_path / "ledger.db"


@pytest.fixture
async def client(ledger_path: Path) -> AsyncIterator[AsyncClient]:
    app = create_app(
        Settings(
            id="a",
            name="Processor A",
            base_latency_ms=0,
            max_concurrency=10,
            approval_rate_domestic=100,
            approval_rate_international=100,
            ledger_path=ledger_path,
            admin_token=SecretStr(ADMIN_TOKEN),
        )
    )
    server = uvicorn.Server(uvicorn.Config(app, port=0, log_level="critical"))
    running = asyncio.create_task(server.serve())
    async with asyncio.timeout(5):
        while not server.started:  # noqa: ASYNC110 (uvicorn offers no event to wait for)
            await asyncio.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    async with AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5) as client:
        yield client
    server.should_exit = True
    await running


async def turn_on(client: AsyncClient, mode: str, **options: Any) -> None:
    response = await client.post("/admin/faults", json={"mode": mode, **options}, headers=ADMIN)
    assert response.status_code == 200


async def turn_off(client: AsyncClient) -> None:
    assert (await client.delete("/admin/faults", headers=ADMIN)).status_code == 204


async def saved_outcome(client: AsyncClient) -> str | None:
    response = await client.get("/transactions/attempt-1")
    return None if response.status_code == 404 else response.json()["outcome"]


@pytest.mark.parametrize(
    ("mode", "status", "outcome", "reason"),
    [
        ("TRANSIENT_REJECTION", 503, "REJECTED", "TEMPORARILY_REFUSED"),
        ("PERMANENT_REJECTION", 400, "REJECTED", "PERMANENTLY_REFUSED"),
        ("OVERLOAD", 503, "REJECTED", "OVERLOADED"),
        ("DECLINE", 200, "DECLINED", None),
    ],
)
async def test_clear_answers_are_final(
    client: AsyncClient, mode: str, status: int, outcome: str, reason: str | None
) -> None:
    await turn_on(client, mode)
    response = await client.post("/authorize", json=CHARGE)
    assert response.status_code == status
    assert (response.json()["outcome"], response.json()["reason"]) == (outcome, reason)

    # Recovering does not turn the old answer into a charge.
    await turn_off(client)
    again = await client.post("/authorize", json=CHARGE)
    assert (again.status_code, again.json()) == (status, response.json())
    new = await client.post("/authorize", json=CHARGE | {"request_key": "attempt-2"})
    assert new.json()["outcome"] == "APPROVED"


async def test_lost_response_still_charges_once(client: AsyncClient, ledger_path: Path) -> None:
    """The most important fault: we see a broken connection, but the customer has paid."""
    await turn_on(client, "LOST_RESPONSE")
    for _ in range(2):
        with pytest.raises(RemoteProtocolError):
            await client.post("/authorize", json=CHARGE)
    assert await saved_outcome(client) == "APPROVED"

    await turn_off(client)
    assert (await client.post("/authorize", json=CHARGE)).json()["outcome"] == "APPROVED"
    assert count_charges(ledger_path) == 1


async def test_delayed_response_is_charged_before_it_answers(client: AsyncClient) -> None:
    await turn_on(client, "DELAYED_RESPONSE", delay_ms=5_000)
    with pytest.raises(ReadTimeout):
        await client.post("/authorize", json=CHARGE, timeout=0.3)
    assert await saved_outcome(client) == "APPROVED"

    await turn_on(client, "DELAYED_RESPONSE", delay_ms=200)
    assert (await client.post("/authorize", json=CHARGE)).json()["outcome"] == "APPROVED"


async def test_timeout_looks_the_same_but_charges_nothing(client: AsyncClient) -> None:
    await turn_on(client, "TIMEOUT")
    with pytest.raises(ReadTimeout):
        await client.post("/authorize", json=CHARGE, timeout=0.3)
    assert await saved_outcome(client) is None

    await turn_on(client, "TIMEOUT", delay_ms=100)
    with pytest.raises(RemoteProtocolError):
        await client.post("/authorize", json=CHARGE)
    assert await saved_outcome(client) is None


async def test_server_error_says_nothing_useful(client: AsyncClient) -> None:
    await turn_on(client, "SERVER_ERROR")
    response = await client.post("/authorize", json=CHARGE)
    assert (response.status_code, response.text) == (500, "Internal Server Error")
    assert await saved_outcome(client) is None


async def test_unavailable_then_recovers_by_itself(client: AsyncClient) -> None:
    assert (await client.post("/authorize", json=CHARGE)).status_code == 200
    await turn_on(client, "UNAVAILABLE", duration_seconds=0.5)
    assert (await client.post("/authorize", json=CHARGE)).status_code == 503
    assert (await client.get("/transactions/attempt-1")).status_code == 503
    health = await client.get("/health")
    assert (health.status_code, health.json()["status"]) == (200, "unavailable")

    await asyncio.sleep(0.6)
    assert (await client.get("/health")).json()["status"] == "ok"
    assert await saved_outcome(client) == "APPROVED"


async def test_extra_latency_only_slows_things_down(client: AsyncClient) -> None:
    await turn_on(client, "EXTRA_LATENCY", delay_ms=300)
    started = time.monotonic()
    assert (await client.post("/authorize", json=CHARGE)).json()["outcome"] == "APPROVED"
    assert time.monotonic() - started >= 0.3


async def test_percentage_affects_the_same_share_every_time(client: AsyncClient) -> None:
    await turn_on(client, "SERVER_ERROR", percentage=30)

    async def failed_keys() -> set[int]:
        failed = set()
        for number in range(200):
            body = CHARGE | {"request_key": f"attempt-{number}"}
            if (await client.post("/authorize", json=body)).status_code == 500:
                failed.add(number)
        return failed

    failed = await failed_keys()
    assert 40 <= len(failed) <= 80
    assert await failed_keys() == failed


@pytest.mark.parametrize(
    "body",
    [
        {"mode": "NOT_A_MODE"},
        {"mode": "DECLINE", "percentage": 0},
        {"mode": "DECLINE", "delay_ms": 100},
        {"mode": "DECLINE", "duration_seconds": 0},
        {"mode": "DECLINE", "typo": 1},
    ],
)
async def test_invalid_faults_are_refused(client: AsyncClient, body: dict[str, Any]) -> None:
    assert (await client.post("/admin/faults", json=body, headers=ADMIN)).status_code == 422


async def test_config_can_change_while_running(client: AsyncClient) -> None:
    change = {"approval_rate_international": 0}
    response = await client.put("/admin/config", json=change, headers=ADMIN)
    assert response.json() == {
        "base_latency_ms": 0,
        "max_concurrency": 10,
        "approval_rate_domestic": 100,
        "approval_rate_international": 0,
    }
    assert (await client.post("/authorize", json=CHARGE)).json()["outcome"] == "DECLINED"
    bad = await client.put("/admin/config", json={"max_concurrency": 0}, headers=ADMIN)
    assert bad.status_code == 422


@pytest.mark.parametrize("headers", [{}, {"X-Admin-Token": "wrong"}])
async def test_switches_need_the_token(client: AsyncClient, headers: dict[str, str]) -> None:
    responses = [
        await client.post("/admin/faults", json={"mode": "DECLINE"}, headers=headers),
        await client.delete("/admin/faults", headers=headers),
        await client.put("/admin/config", json={"max_concurrency": 1}, headers=headers),
    ]
    assert [response.status_code for response in responses] == [401, 401, 401]
    assert (await client.post("/authorize", json=CHARGE)).json()["outcome"] == "APPROVED"
