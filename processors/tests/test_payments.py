import asyncio
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import create_app

CHARGE: dict[str, Any] = {
    "request_key": "attempt-1",
    "amount_minor": 500,
    "currency": "USD",
    "issuer_country": "NP",
    "network": "VISA",
}


@asynccontextmanager
async def running_processor(ledger_path: Path) -> AsyncIterator[AsyncClient]:
    app = create_app(
        Settings(
            id="a",
            name="Processor A",
            base_latency_ms=0,
            max_concurrency=10,
            ledger_path=ledger_path,
        )
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
    ):
        yield client


@pytest.fixture
def ledger_path(tmp_path: Path) -> Path:
    return tmp_path / "ledger.db"


@pytest.fixture
async def client(ledger_path: Path) -> AsyncIterator[AsyncClient]:
    async with running_processor(ledger_path) as client:
        yield client


def count_charges(ledger_path: Path) -> int:
    """Reads the file directly, so it sees only what was really saved."""
    connection = sqlite3.connect(ledger_path)
    try:
        count: int = connection.execute("SELECT count(*) FROM entries").fetchone()[0]
        return count
    finally:
        connection.close()


async def test_charge_and_look_it_up(client: AsyncClient) -> None:
    response = await client.post("/authorize", json=CHARGE)
    assert response.status_code == 200
    charge = response.json()
    assert charge["request_key"] == "attempt-1"
    assert charge["outcome"] == "APPROVED"
    assert (charge["amount_minor"], charge["currency"]) == (500, "USD")
    assert charge["transaction_id"]

    found = await client.get("/transactions/attempt-1")
    assert found.status_code == 200
    assert found.json() == charge


async def test_unknown_transaction(client: AsyncClient) -> None:
    assert (await client.get("/transactions/never-sent")).status_code == 404


async def test_100_identical_requests_charge_once(client: AsyncClient, ledger_path: Path) -> None:
    responses = await asyncio.gather(*(client.post("/authorize", json=CHARGE) for _ in range(100)))
    assert {response.status_code for response in responses} == {200}
    assert len({response.json()["transaction_id"] for response in responses}) == 1
    assert count_charges(ledger_path) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"amount_minor": 501},
        {"currency": "EUR"},
        {"issuer_country": "US"},
        {"network": "MASTERCARD"},
    ],
)
async def test_same_key_with_different_details_is_refused(
    client: AsyncClient, ledger_path: Path, change: dict[str, Any]
) -> None:
    first = (await client.post("/authorize", json=CHARGE)).json()
    assert (await client.post("/authorize", json=CHARGE | change)).status_code == 409
    assert count_charges(ledger_path) == 1
    assert (await client.get("/transactions/attempt-1")).json() == first


async def test_charge_survives_a_restart(ledger_path: Path) -> None:
    async with running_processor(ledger_path) as client:
        before = (await client.post("/authorize", json=CHARGE)).json()
    async with running_processor(ledger_path) as client:
        assert (await client.get("/transactions/attempt-1")).json() == before
        assert (await client.post("/authorize", json=CHARGE)).json() == before
    assert count_charges(ledger_path) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"request_key": ""},
        {"request_key": "has/slash"},
        {"amount_minor": 0},
        {"amount_minor": 2**63},
        {"currency": "usd"},
        {"issuer_country": "NPL"},
        {"network": "AMEX"},
        {"card_number": "not-allowed"},
    ],
)
async def test_invalid_charges_are_refused_and_not_saved(
    client: AsyncClient, ledger_path: Path, change: dict[str, Any]
) -> None:
    assert (await client.post("/authorize", json=CHARGE | change)).status_code == 422
    assert count_charges(ledger_path) == 0
