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
async def running_processor(ledger_path: Path, **changes: Any) -> AsyncIterator[AsyncClient]:
    values: dict[str, Any] = {
        "id": "a",
        "name": "Processor A",
        "base_latency_ms": 0,
        "max_concurrency": 10,
        "approval_rate_domestic": 100,
        "approval_rate_international": 100,
        "ledger_path": ledger_path,
        **changes,
    }
    app = create_app(Settings(**values))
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


async def test_a_decline_is_a_normal_answer(ledger_path: Path) -> None:
    async with running_processor(ledger_path, approval_rate_international=0) as client:
        response = await client.post("/authorize", json=CHARGE)
        assert response.status_code == 200
        assert response.json()["outcome"] == "DECLINED"
        us_card = CHARGE | {"request_key": "attempt-2", "issuer_country": "US"}
        assert (await client.post("/authorize", json=us_card)).json()["outcome"] == "APPROVED"


async def test_a_full_processor_refuses_the_rest(ledger_path: Path) -> None:
    async with running_processor(ledger_path, base_latency_ms=300, max_concurrency=3) as client:
        charges = [CHARGE | {"request_key": f"attempt-{n}"} for n in range(10)]
        responses = await asyncio.gather(
            *(client.post("/authorize", json=charge) for charge in charges)
        )
        assert sorted(response.status_code for response in responses) == [200] * 3 + [503] * 7

        # The refusal is final, even now that the processor is free again.
        refused = next(r.json() for r in responses if r.status_code == 503)
        assert (refused["outcome"], refused["reason"]) == ("REJECTED", "OVERLOADED")
        again = await client.post(
            "/authorize", json=CHARGE | {"request_key": refused["request_key"]}
        )
        assert (again.status_code, again.json()) == (503, refused)

        # New charges are welcome.
        new = await client.post("/authorize", json=CHARGE | {"request_key": "later"})
        assert new.status_code == 200


async def test_repeats_do_not_use_up_capacity(ledger_path: Path) -> None:
    """Repeats of one charge join it, so they cannot fill the processor and get it refused."""
    async with running_processor(ledger_path, base_latency_ms=100, max_concurrency=1) as client:
        responses = await asyncio.gather(
            *(client.post("/authorize", json=CHARGE) for _ in range(20))
        )
    assert {response.status_code for response in responses} == {200}
    assert count_charges(ledger_path) == 1


async def test_different_details_during_a_charge_are_refused(ledger_path: Path) -> None:
    async with running_processor(ledger_path, base_latency_ms=200) as client:
        first = asyncio.create_task(client.post("/authorize", json=CHARGE))
        await asyncio.sleep(0.05)
        changed = await client.post("/authorize", json=CHARGE | {"amount_minor": 501})
        assert changed.status_code == 409
        assert (await first).status_code == 200


async def test_charge_is_recorded_even_if_the_caller_gives_up(ledger_path: Path) -> None:
    async with running_processor(ledger_path, base_latency_ms=200) as client:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await client.post("/authorize", json=CHARGE)
        assert (await client.get("/transactions/attempt-1")).status_code == 404
    assert count_charges(ledger_path) == 1
