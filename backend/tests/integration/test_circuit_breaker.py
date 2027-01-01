"""The breakers on real Redis, with a clock the tests control."""

import asyncio
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis

from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.circuit_breaker import BreakerState, CircuitBreakers
from tests.integration.helpers import ADMIN, PretendProcessors, private_redis
from tests.integration.real_processor import free_port

pytestmark = pytest.mark.integration

CLOSED, OPEN, HALF_OPEN = BreakerState.CLOSED, BreakerState.OPEN, BreakerState.HALF_OPEN

APPROVED = ChargeResult(ChargeOutcome.APPROVED, 12)
DECLINED = ChargeResult(ChargeOutcome.DECLINED, 12)
TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT")
OVERLOADED = ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="OVERLOADED")


class Breaker:
    """A's breaker, as two backends see it."""

    def __init__(self, redis: Redis, prefix: str) -> None:
        self.now = 1_000_000.0
        self.backends = [
            CircuitBreakers(redis, prefix=prefix, clock=lambda: self.now) for _ in range(2)
        ]

    async def state(self, processor_id: str = "a") -> BreakerState:
        first, second = [await backend.states([processor_id]) for backend in self.backends]
        assert first is not None and first == second
        return first[processor_id]

    async def record(self, *results: ChargeResult) -> None:
        for result in results:
            await self.backends[0].record("a", uuid4(), result)

    async def start(self) -> UUID | None:
        """None if the payment was not let through."""
        attempt_id = uuid4()
        return attempt_id if await self.backends[0].acquire("a", attempt_id) else None

    async def finish(self, attempt_id: UUID | None, result: ChargeResult) -> None:
        assert attempt_id is not None
        await self.backends[1].record("a", attempt_id, result)

    async def open_and_wait(self) -> None:
        await self.record(*[TIMED_OUT] * 5)
        self.now += 30
        assert await self.state() is HALF_OPEN


@pytest.fixture
async def breaker() -> AsyncIterator[Breaker]:
    async with private_redis() as (redis, prefix):
        yield Breaker(redis, prefix)


async def test_opens_after_five_failures(breaker: Breaker) -> None:
    await breaker.record(*[TIMED_OUT] * 4)
    assert await breaker.state() is CLOSED
    assert await breaker.start() is not None
    await breaker.record(TIMED_OUT)
    assert await breaker.state() is OPEN
    assert await breaker.start() is None
    # The others are not affected.
    assert await breaker.state("b") is CLOSED


async def test_opens_only_if_at_least_half_failed(breaker: Breaker) -> None:
    await breaker.record(*[APPROVED] * 6, *[TIMED_OUT] * 5)
    assert await breaker.state() is CLOSED
    await breaker.record(TIMED_OUT)
    assert await breaker.state() is OPEN


async def test_old_failures_do_not_count(breaker: Breaker) -> None:
    await breaker.record(*[TIMED_OUT] * 4)
    breaker.now += 31
    await breaker.record(*[TIMED_OUT] * 4)
    assert await breaker.state() is CLOSED


@pytest.mark.parametrize(
    "result",
    [
        DECLINED,
        OVERLOADED,
        ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="PERMANENTLY_REFUSED"),
    ],
)
async def test_these_never_open_it(breaker: Breaker, result: ChargeResult) -> None:
    await breaker.record(*[result] * 50)
    assert await breaker.state() is CLOSED


async def test_stays_open_for_30_seconds(breaker: Breaker) -> None:
    await breaker.record(*[TIMED_OUT] * 5)
    breaker.now += 29.9
    assert await breaker.state() is OPEN
    assert await breaker.start() is None
    breaker.now += 0.1
    assert await breaker.state() is HALF_OPEN
    assert await breaker.start() is not None


async def test_100_payments_together_get_three_test_places(breaker: Breaker) -> None:
    await breaker.open_and_wait()
    allowed = await asyncio.gather(
        *(breaker.backends[i % 2].acquire("a", uuid4()) for i in range(100))
    )
    assert sum(allowed) == 3


async def test_closes_after_three_tests_work(breaker: Breaker) -> None:
    await breaker.open_and_wait()
    for result in (APPROVED, DECLINED):
        await breaker.finish(await breaker.start(), result)
        assert await breaker.state() is HALF_OPEN
    # Two have worked, so there is one place left.
    last = await breaker.start()
    assert await breaker.start() is None
    await breaker.finish(last, APPROVED)
    assert await breaker.state() is CLOSED
    # It starts afresh: the old failures are forgotten.
    await breaker.record(*[TIMED_OUT] * 4)
    assert await breaker.state() is CLOSED


async def test_opens_again_if_one_test_fails(breaker: Breaker) -> None:
    await breaker.open_and_wait()
    first, second, third = [await breaker.start() for _ in range(3)]
    await breaker.finish(first, APPROVED)
    await breaker.finish(second, TIMED_OUT)
    assert await breaker.state() is OPEN
    # The last one belongs to a round that is over.
    await breaker.finish(third, APPROVED)
    breaker.now += 29.9
    assert await breaker.state() is OPEN
    breaker.now += 0.1
    # A full new round: the test that worked before does not count.
    assert [await breaker.start() is not None for _ in range(4)] == [True, True, True, False]


async def test_results_from_before_it_opened_change_nothing(breaker: Breaker) -> None:
    early = [await breaker.start() for _ in range(4)]
    await breaker.open_and_wait()
    await breaker.finish(early[0], TIMED_OUT)
    for attempt_id in early[1:]:
        await breaker.finish(attempt_id, APPROVED)
    assert await breaker.state() is HALF_OPEN


async def test_places_of_crashed_tests_are_freed(breaker: Breaker) -> None:
    await breaker.open_and_wait()
    for _ in range(3):
        assert await breaker.start() is not None
    breaker.now += 29
    assert await breaker.start() is None
    breaker.now += 1
    assert await breaker.start() is not None


async def test_overloaded_test_frees_its_place_and_decides_nothing(breaker: Breaker) -> None:
    await breaker.open_and_wait()
    for _ in range(5):
        await breaker.finish(await breaker.start(), OVERLOADED)
    assert await breaker.state() is HALF_OPEN


async def test_without_redis_every_breaker_counts_as_closed() -> None:
    redis = Redis(host="127.0.0.1", port=free_port())
    breakers = CircuitBreakers(redis)
    await breakers.record("a", uuid4(), TIMED_OUT)
    assert await breakers.acquire("a", uuid4())
    assert await breakers.states(["a"]) is None
    await redis.aclose()


async def test_payments_are_reported_to_the_breaker(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    async def state() -> str:
        response = await client.get("/api/v1/admin/processors/c/metrics", headers=ADMIN)
        found: str = response.json()["circuit_breaker"]
        return found

    processors.result = TIMED_OUT
    for count in range(5):
        assert await state() == "CLOSED", count
        order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
        await client.post(
            "/api/v1/payments",
            json={"order_id": order.json()["id"], "card_profile_id": "NP-01"},
            headers={"Idempotency-Key": f"key-{uuid4()}"},
        )
    assert await state() == "OPEN"
