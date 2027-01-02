"""The rule that completes Milestone 5: many requests and failing processors, all at once, never
break the rules about money.

Real processors break in every way they can while customers pay. Afterwards we compare our
database with the processors' ledgers.
"""

import asyncio
from collections import Counter
from collections.abc import AsyncIterator, Iterator
from random import Random
from typing import Any
from uuid import UUID

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.domain.routing import RoutingPolicy
from app.main import create_app
from app.models import PaymentAttempt, RoutingDecision
from app.services.circuit_breaker import BreakerRules
from app.services.leases import mark_expired_attempts_unknown
from tests.integration.bad_day import CARDS, CUSTOMERS, customer, keep_breaking
from tests.integration.end_to_end import app_using, check_against_ledgers, new_request, pay
from tests.integration.helpers import set_routing_policy
from tests.integration.real_processor import RealProcessor, running

pytestmark = pytest.mark.integration

# Everything is much faster than in real life, so that a lot happens in one day.
TIMEOUT_SECONDS = 0.5
LEASE_SECONDS = 1.0
BREAKERS = BreakerRules(window_seconds=2, open_seconds=0.4, max_test_seconds=LEASE_SECONDS)


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, RealProcessor]]:
    folder = tmp_path_factory.mktemp("processors")
    processors = {id: RealProcessor(id, folder, latency_ms=40) for id in "abc"}
    with running(*processors.values()):
        yield processors


@pytest.fixture
def app(database_engine: Engine) -> FastAPI:
    fast = {
        "processor_total_timeout_seconds": TIMEOUT_SECONDS,
        "attempt_lease_seconds": LEASE_SECONDS,
    }
    return create_app(get_settings().model_copy(update=fast))


@pytest.fixture
async def client(
    app: FastAPI,
    real: dict[str, RealProcessor],
    routing_policy: RoutingPolicy,
    database_engine: Engine,
) -> AsyncIterator[AsyncClient]:
    set_routing_policy(database_engine, routing_policy)
    async with app_using(real.values(), TIMEOUT_SECONDS, app=app, breaker_rules=BREAKERS) as client:
        yield client


async def keep_marking_expired(app: FastAPI, day_over: asyncio.Event) -> None:
    """The part of the sweeper that this test needs."""
    while not day_over.is_set():
        async with app.state.sessions() as session:
            await mark_expired_attempts_unknown(session)
        await asyncio.sleep(0.1)


async def final_payment(client: AsyncClient, request: dict[str, Any]) -> dict[str, Any]:
    response = await pay(client, request)
    body: dict[str, Any] = response.json()
    if response.status_code == 409:
        # The customer's other key got there first.
        body = (await client.get(f"/api/v1/payments/{body['detail']['payment_id']}")).json()
    return body


@pytest.mark.parametrize("routing_policy", RoutingPolicy)
async def test_a_very_bad_day(
    app: FastAPI,
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    routing_policy: RoutingPolicy,
) -> None:
    seed = f"bad day {routing_policy}"
    random = Random(seed)
    requests = [await new_request(client, random.choice(CARDS)) for _ in range(CUSTOMERS)]

    day_over = asyncio.Event()
    async with asyncio.TaskGroup() as background:
        for id, processor in real.items():
            background.create_task(keep_breaking(processor, Random(f"{seed} {id}"), day_over))
        for _ in range(2):
            background.create_task(keep_marking_expired(app, day_over))
        async with asyncio.TaskGroup() as customers:
            for number, request in enumerate(requests):
                customers.create_task(customer(client, request, Random(f"{seed} {number}")))
        day_over.set()

    # Let the last leases run out, and the last delayed charges arrive.
    await asyncio.sleep(LEASE_SECONDS + 0.2)
    async with app.state.sessions() as session:
        await mark_expired_attempts_unknown(session)

    # Every customer comes back to look. This also starts the payments whose backend was lost
    # before it called anyone.
    payments = [await final_payment(client, request) for request in requests]
    ids = [payment["payment_id"] for payment in payments]
    assert len(set(ids)) == CUSTOMERS
    check_against_ledgers(database_engine, real.values(), ids)

    # It really was a bad day. Otherwise, passing would prove little.
    statuses = Counter(payment["status"] for payment in payments)
    saved = what_happened(database_engine, ids)
    print(routing_policy, dict(statuses), dict(saved))
    assert min(statuses["SUCCEEDED"], statuses["FAILED"], statuses["UNKNOWN"]) > 0
    assert saved["failed over"] > 0
    assert saved["lease expired"] > 0
    assert saved["circuit open"] > 0

    # And it is over: everyone who pays now succeeds, whatever card they use.
    for card in sorted(set(CARDS)):
        after = (await pay(client, await new_request(client, card))).json()
        assert after["status"] == "SUCCEEDED", after


def what_happened(engine: Engine, payment_ids: list[str]) -> Counter[str]:
    ids = [UUID(payment_id) for payment_id in payment_ids]
    counts: Counter[str] = Counter()
    with Session(engine) as session:
        for attempt in session.scalars(
            select(PaymentAttempt).where(PaymentAttempt.payment_id.in_(ids))
        ):
            counts["failed over"] += attempt.attempt_number > 1
            counts["lease expired"] += attempt.failure_code == "LEASE_EXPIRED"
        for excluded in session.scalars(
            select(RoutingDecision.excluded_processors).where(RoutingDecision.payment_id.in_(ids))
        ):
            counts["circuit open"] += any("CIRCUIT_OPEN" in why for why in excluded.values())
    return counts


async def test_every_processor_breaks_and_recovers(
    app: FastAPI, client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine
) -> None:
    async def states() -> set[str]:
        return set((await app.state.breakers.states(list(real))).values())

    async def pay_now() -> dict[str, Any]:
        payment: dict[str, Any] = (await pay(client, await new_request(client))).json()
        return payment

    for processor in real.values():
        await processor.set_fault({"mode": "SERVER_ERROR"})
    payments = [await pay_now() for _ in range(15)]
    assert await states() == {"OPEN"}
    payments.append(await pay_now())
    assert (payments[-1]["failure_code"], payments[-1]["attempt_count"]) == (
        "NO_ELIGIBLE_PROCESSOR",
        0,
    )

    for processor in real.values():
        await processor.set_fault(None)
    await asyncio.sleep(BREAKERS.open_seconds)
    assert await states() == {"HALF_OPEN"}
    after = [await pay_now() for _ in range(9)]
    assert {payment["status"] for payment in after} == {"SUCCEEDED"}
    assert Counter(payment["processor"] for payment in after) == {
        "Processor A": 3,
        "Processor B": 3,
        "Processor C": 3,
    }
    assert await states() == {"CLOSED"}
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in payments + after]
    )
