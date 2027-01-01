"""The whole path: our API, our database and real processors.

Every test ends by comparing what we believe with what the processors' ledgers say happened.
"""

import asyncio
import signal
from collections import Counter
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from httpx import AsyncClient
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from app.domain.routing import RoutingPolicy
from app.models import Payment
from tests.integration.end_to_end import app_using, check_against_ledgers, new_request, pay
from tests.integration.helpers import set_routing_policy
from tests.integration.real_processor import RealProcessor, running

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, RealProcessor]]:
    folder = tmp_path_factory.mktemp("processors")
    processors = {
        "a": RealProcessor("a", folder),
        "b": RealProcessor("b", folder, latency_ms=150, max_concurrency=10),
        "c": RealProcessor("c", folder),
    }
    with running(*processors.values()):
        yield processors


@pytest.fixture
async def client(
    real: dict[str, RealProcessor], routing_policy: RoutingPolicy, database_engine: Engine
) -> AsyncIterator[AsyncClient]:
    set_routing_policy(database_engine, routing_policy)
    async with app_using(real.values(), timeout_seconds=1) as client:
        yield client
    for processor in real.values():
        await processor.set_fault(None)


@pytest.mark.parametrize(
    ("card", "processor_id"),
    [
        ("US-01", "a"),
        ("UK-01", "a"),
        ("DE-01", "a"),
        ("IN-01", "b"),
        ("JP-01", "b"),
        ("NP-01", "c"),
    ],
)
async def test_every_card_and_every_processor(
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    card: str,
    processor_id: str,
) -> None:
    before = len(real[processor_id].ledger())
    response = await pay(client, await new_request(client, card))
    payment = response.json()
    assert (response.status_code, payment["status"]) == (201, "SUCCEEDED")
    assert payment["processor"] == f"Processor {processor_id.upper()}"
    order = await client.get(f"/api/v1/orders/{payment['order_id']}")
    assert order.json()["status"] == "PAID"
    assert len(real[processor_id].ledger()) == before + 1
    check_against_ledgers(database_engine, real.values(), [payment["payment_id"]])


# With this policy, every US card goes to B.
@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_COST])
@pytest.mark.parametrize(
    ("fault", "final_status"), [(None, "SUCCEEDED"), ({"mode": "LOST_RESPONSE"}, "UNKNOWN")]
)
async def test_100_identical_requests_charge_once(
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    fault: dict[str, Any] | None,
    final_status: str,
) -> None:
    await real["b"].set_fault(fault)
    before = len(real["b"].ledger())
    request = await new_request(client)
    responses = await asyncio.gather(*(pay(client, request) for _ in range(100)))

    assert Counter(response.status_code for response in responses) == {201: 1, 200: 99}
    ids = {response.json()["payment_id"] for response in responses}
    assert len(ids) == 1
    # Repeats may have been answered while the charge was still going on.
    assert {response.json()["status"] for response in responses} <= {"PROCESSING", final_status}
    payment = (await pay(client, request)).json()
    assert (payment["status"], payment["attempt_count"]) == (final_status, 1)

    entries = list(real["b"].ledger().values())[before:]
    assert entries == ["APPROVED"], "the card must be charged exactly once"
    check_against_ledgers(database_engine, real.values(), ids)


@pytest.mark.parametrize(
    ("fault", "payment_status", "category", "ledger"),
    [
        ({"mode": "DECLINE"}, "FAILED", "PERMANENT", "DECLINED"),
        ({"mode": "OVERLOAD"}, "FAILED", "TRANSIENT", "REJECTED"),
        ({"mode": "TRANSIENT_REJECTION"}, "FAILED", "TRANSIENT", "REJECTED"),
        ({"mode": "PERMANENT_REJECTION"}, "FAILED", "PERMANENT", "REJECTED"),
        ({"mode": "EXTRA_LATENCY", "delay_ms": 200}, "SUCCEEDED", None, "APPROVED"),
        ({"mode": "UNAVAILABLE"}, "UNKNOWN", "AMBIGUOUS", None),
        ({"mode": "SERVER_ERROR"}, "UNKNOWN", "AMBIGUOUS", None),
        ({"mode": "TIMEOUT"}, "UNKNOWN", "AMBIGUOUS", None),
        ({"mode": "DELAYED_RESPONSE"}, "UNKNOWN", "AMBIGUOUS", "APPROVED"),
        ({"mode": "LOST_RESPONSE"}, "UNKNOWN", "AMBIGUOUS", "APPROVED"),
    ],
    ids=lambda value: value["mode"] if isinstance(value, dict) else "",
)
async def test_every_fault(
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    fault: dict[str, Any],
    payment_status: str,
    category: str | None,
    ledger: str | None,
) -> None:
    await real["c"].set_fault(fault)
    request = await new_request(client, "NP-01")
    payment = (await pay(client, request)).json()
    assert payment["status"] == payment_status

    # Once the processor is healthy again, repeating the request still charges nothing new.
    await real["c"].set_fault(None)
    assert (await pay(client, request)).json() == payment
    attempts = (await client.get(f"/api/v1/payments/{payment['payment_id']}/attempts")).json()
    assert len(attempts) == 1
    assert attempts[0]["failure_category"] == category
    assert real["c"].ledger().get(attempts[0]["attempt_id"]) == ledger
    check_against_ledgers(database_engine, real.values(), [payment["payment_id"]])


async def test_processor_killed_during_a_charge(tmp_path: Path, database_engine: Engine) -> None:
    processor = RealProcessor("a", tmp_path, latency_ms=3_000)
    with running(processor):
        async with app_using([processor], timeout_seconds=10) as client:
            request = await new_request(client)
            paying = asyncio.create_task(pay(client, request))
            await asyncio.sleep(0.5)
            assert not paying.done()
            processor.stop(signal.SIGKILL)
            payment = (await paying).json()
            assert payment["status"] == "UNKNOWN"

            # It comes back with the same ledger. We still must not charge again by ourselves.
            processor.start()
            processor.wait_until_ready()
            assert (await pay(client, request)).json() == payment
            check_against_ledgers(database_engine, [processor], [payment["payment_id"]])


async def test_stopped_processor(tmp_path: Path, database_engine: Engine) -> None:
    """Nothing can be sent, and nobody else accepts this card, so the payment has failed."""
    processor = RealProcessor("c", tmp_path)
    with running(processor):
        async with app_using([processor], timeout_seconds=1) as client:
            processor.stop()
            payment = (await pay(client, await new_request(client, "NP-01"))).json()
    assert (payment["status"], payment["failure_code"]) == ("FAILED", "COULD_NOT_CONNECT")
    check_against_ledgers(database_engine, [processor], [payment["payment_id"]])


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_COST])
@pytest.mark.parametrize("mode", ["OVERLOAD", "TRANSIENT_REJECTION"])
async def test_100_identical_requests_charge_once_during_failover(
    client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine, mode: str
) -> None:
    def approved() -> int:
        return sum(list(p.ledger().values()).count("APPROVED") for p in real.values())

    await real["b"].set_fault({"mode": mode})
    before = approved()
    request = await new_request(client)
    responses = await asyncio.gather(*(pay(client, request) for _ in range(100)))
    assert Counter(response.status_code for response in responses) == {201: 1, 200: 99}
    payment = (await pay(client, request)).json()
    assert (payment["status"], payment["processor"]) == ("SUCCEEDED", "Processor C")
    assert payment["attempt_count"] == 2
    assert approved() == before + 1, "the card must be charged exactly once"
    check_against_ledgers(database_engine, real.values(), [payment["payment_id"]])


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_COST])
async def test_more_payments_than_one_processor_can_take(
    client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine
) -> None:
    """B can take 10 at once. The others go to C or A, and fail only if all three are full."""
    requests = [await new_request(client) for _ in range(50)]
    responses = await asyncio.gather(*(pay(client, request) for request in requests))
    payments = [response.json() for response in responses]

    statuses = Counter(payment["status"] for payment in payments)
    assert set(statuses) <= {"SUCCEEDED", "FAILED"}
    assert statuses["SUCCEEDED"] > 10
    for payment in payments:
        if payment["status"] == "FAILED":
            # Refused by a processor, or never sent because routing saw that all were full.
            sent = payment["attempt_count"] > 0
            assert payment["failure_code"] == ("OVERLOADED" if sent else "NO_ELIGIBLE_PROCESSOR")
    used = {payment["processor"] for payment in payments if payment["status"] == "SUCCEEDED"}
    assert "Processor B" in used and len(used) > 1
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in payments]
    )
    with Session(database_engine) as session:
        stuck = session.scalar(
            select(func.count())
            .select_from(Payment)
            .where(
                Payment.id.in_([UUID(payment["payment_id"]) for payment in payments]),
                Payment.completed_at.is_(None),
            )
        )
    assert stuck == 0


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.WEIGHTED])
async def test_weighted_routing_leaves_a_processor_that_starts_failing(
    client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine
) -> None:
    async def pay_in_turn(count: int) -> list[dict[str, Any]]:
        return [(await pay(client, await new_request(client))).json() for _ in range(count)]

    async def chosen(payment: dict[str, Any]) -> str:
        url = f"/api/v1/payments/{payment['payment_id']}/routing"
        selected: str = (await client.get(url)).json()[0]["selected_processor_id"]
        return selected

    learning = await pay_in_turn(16)
    favourite = await chosen(learning[-1])
    await real[favourite].set_fault({"mode": "LOST_RESPONSE"})
    later = await pay_in_turn(10)
    times_chosen = [await chosen(payment) for payment in later].count(favourite)
    assert 1 <= times_chosen <= 3
    assert Counter(payment["status"] for payment in later) == {
        "UNKNOWN": times_chosen,
        "SUCCEEDED": 10 - times_chosen,
    }
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in learning + later]
    )
