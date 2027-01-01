"""Routing obeys the circuit breakers and the processors' limits, under every policy."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import Engine, update
from sqlalchemy.orm import Session

from app.domain.routing import RoutingPolicy
from app.models import Payment
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.circuit_breaker import BreakerState, CircuitBreakers
from app.services.processor_metrics import ProcessorMetrics
from tests.integration.helpers import PretendProcessors, private_breakers

pytestmark = pytest.mark.integration

TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT")
REFUSED = ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="OVERLOADED")

every_policy = pytest.mark.parametrize("routing_policy", RoutingPolicy)


@dataclass
class Clock:
    now: float = 1_000_000.0


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
async def breakers(clock: Clock) -> AsyncIterator[CircuitBreakers]:
    """Replaces the one in conftest.py, so that the tests control the time."""
    async with private_breakers(clock=lambda: clock.now) as breakers:
        yield breakers


async def open_breaker(breakers: CircuitBreakers, processor_id: str) -> None:
    for _ in range(5):
        await breakers.record(processor_id, uuid4(), TIMED_OUT)


async def state(breakers: CircuitBreakers, processor_id: str) -> BreakerState:
    states = await breakers.states([processor_id])
    assert states is not None
    return states[processor_id]


async def new_request(client: AsyncClient, card: str = "US-01") -> dict[str, Any]:
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    return {
        "json": {"order_id": order.json()["id"], "card_profile_id": card},
        "headers": {"Idempotency-Key": f"key-{uuid4()}"},
    }


async def pay(client: AsyncClient, card: str = "US-01") -> dict[str, Any]:
    response = await client.post("/api/v1/payments", **await new_request(client, card))
    payment: dict[str, Any] = response.json()
    return payment


async def exclusions(client: AsyncClient, payment: dict[str, Any]) -> list[dict[str, list[str]]]:
    response = await client.get(f"/api/v1/payments/{payment['payment_id']}/routing")
    return [decision["excluded_processors"] for decision in response.json()]


def asked(processors: PretendProcessors) -> list[str]:
    return [processor_id for processor_id, _ in processors.calls]


@every_policy
async def test_open_breaker_gets_no_payments(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers
) -> None:
    await open_breaker(breakers, "b")
    payments = [await pay(client) for _ in range(12)]
    assert {payment["status"] for payment in payments} == {"SUCCEEDED"}
    assert "b" not in asked(processors)
    assert await exclusions(client, payments[0]) == [{"b": ["CIRCUIT_OPEN"]}]


@every_policy
async def test_full_processor_gets_no_payments(
    client: AsyncClient, processors: PretendProcessors, metrics: ProcessorMetrics
) -> None:
    for _ in range(25):
        await metrics.started("b", uuid4())
    payments = [await pay(client) for _ in range(6)]
    assert "b" not in asked(processors)
    assert await exclusions(client, payments[0]) == [{"b": ["AT_CAPACITY"]}]


async def test_breaks_and_recovers(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers, clock: Clock
) -> None:
    processors.results["a"] = TIMED_OUT
    broken = [await pay(client) for _ in range(15)]
    assert [payment["status"] for payment in broken].count("UNKNOWN") == 5
    assert await state(breakers, "a") is BreakerState.OPEN

    processors.calls.clear()
    clock.now += 29
    await asyncio.gather(*(pay(client) for _ in range(9)))
    assert "a" not in asked(processors)

    del processors.results["a"]
    clock.now += 1
    processors.calls.clear()
    for _ in range(9):
        await pay(client)
    assert asked(processors).count("a") == 3
    assert await state(breakers, "a") is BreakerState.CLOSED


async def test_failed_test_opens_it_again(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers, clock: Clock
) -> None:
    await open_breaker(breakers, "a")
    clock.now += 30
    processors.results["a"] = TIMED_OUT
    payments = [await pay(client) for _ in range(9)]
    assert asked(processors).count("a") == 1
    assert [payment["status"] for payment in payments].count("UNKNOWN") == 1
    assert await state(breakers, "a") is BreakerState.OPEN


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_COST])
async def test_only_three_tests_when_many_payments_arrive_together(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers, clock: Clock
) -> None:
    """With this policy, all of them want B."""
    await open_breaker(breakers, "b")
    clock.now += 30
    requests = [await new_request(client) for _ in range(15)]
    may_finish = asyncio.Event()
    all_started = asyncio.Event()

    async def hold() -> None:
        if len(processors.calls) == len(requests):
            all_started.set()
        await may_finish.wait()

    processors.during_call = hold
    paying = [
        asyncio.create_task(client.post("/api/v1/payments", **request)) for request in requests
    ]
    async with asyncio.timeout(10):
        await all_started.wait()
    may_finish.set()
    responses = await asyncio.gather(*paying)
    assert asked(processors).count("b") == 3
    assert {response.json()["status"] for response in responses} == {"SUCCEEDED"}
    assert await state(breakers, "b") is BreakerState.CLOSED


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_COST])
async def test_repeated_requests_do_not_use_up_the_test_places(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers, clock: Clock
) -> None:
    await open_breaker(breakers, "b")
    clock.now += 30
    request = await new_request(client)
    await asyncio.gather(*(client.post("/api/v1/payments", **request) for _ in range(50)))
    assert len(processors.calls) == 1
    used = asked(processors).count("b")
    free = [await breakers.acquire("b", uuid4()) for _ in range(4)].count(True)
    assert free == 3 - used


async def test_nobody_is_left(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers
) -> None:
    await open_breaker(breakers, "c")
    payment = await pay(client, "NP-01")
    assert (payment["status"], payment["failure_code"]) == ("FAILED", "NO_ELIGIBLE_PROCESSOR")
    assert processors.calls == []
    assert await exclusions(client, payment) == [
        {"a": ["COUNTRY_NOT_SUPPORTED"], "b": ["COUNTRY_NOT_SUPPORTED"], "c": ["CIRCUIT_OPEN"]}
    ]


async def test_failover_avoids_an_open_breaker(
    client: AsyncClient, processors: PretendProcessors, breakers: CircuitBreakers
) -> None:
    await open_breaker(breakers, "b")
    processors.results["a"] = REFUSED
    payment = await pay(client)
    assert payment["status"] == "SUCCEEDED"
    assert asked(processors) == ["a", "c"]
    _, second = await exclusions(client, payment)
    assert second == {"a": ["ALREADY_TRIED"], "b": ["CIRCUIT_OPEN"]}


async def test_failover_that_comes_too_late_gives_back_its_test_place(
    client: AsyncClient,
    processors: PretendProcessors,
    breakers: CircuitBreakers,
    clock: Clock,
    database_engine: Engine,
) -> None:
    """Someone else takes over the payment while A is being asked."""
    await open_breaker(breakers, "b")
    await open_breaker(breakers, "c")
    clock.now += 30
    request = await new_request(client)

    async def someone_else() -> None:
        with Session(database_engine) as other:
            other.execute(
                update(Payment)
                .where(Payment.order_id == request["json"]["order_id"])
                .values(status="UNKNOWN", version=Payment.version + 1)
            )
            other.commit()

    processors.results["a"] = REFUSED
    processors.during_call = someone_else
    await client.post("/api/v1/payments", **request)
    assert asked(processors) == ["a"]
    for processor_id in "bc":
        free = [await breakers.acquire(processor_id, uuid4()) for _ in range(4)]
        assert free.count(True) == 3
