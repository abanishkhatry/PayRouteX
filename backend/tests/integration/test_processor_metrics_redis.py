import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import Engine

from app.domain.routing import ProcessorStats, RoutingPolicy
from app.main import create_app
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.circuit_breaker import CircuitBreakers
from app.services.processor_metrics import ProcessorMetrics
from tests.integration.helpers import ADMIN, PretendProcessors, private_metrics, set_routing_policy
from tests.integration.real_processor import free_port

pytestmark = pytest.mark.integration

APPROVED = ChargeResult(ChargeOutcome.APPROVED, 12)


async def stats(metrics: ProcessorMetrics, processor_id: str = "c") -> ProcessorStats:
    everything = await metrics.read(["a", "b", "c"])
    assert everything is not None
    return everything[processor_id]


async def pay(client: AsyncClient) -> dict[str, Any]:
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    response = await client.post(
        "/api/v1/payments",
        json={"order_id": order.json()["id"], "card_profile_id": "NP-01"},
        headers={"Idempotency-Key": f"key-{uuid4()}"},
    )
    assert response.status_code == 201
    payment: dict[str, Any] = response.json()
    return payment


async def test_payments_are_measured(
    client: AsyncClient, processors: PretendProcessors, metrics: ProcessorMetrics
) -> None:
    for result in (
        APPROVED,
        ChargeResult(ChargeOutcome.DECLINED, 20),
        ChargeResult(ChargeOutcome.UNKNOWN, 3000, reason="TIMED_OUT"),
        ChargeResult(ChargeOutcome.NOT_CHARGED, 5, reason="OVERLOADED"),
    ):
        processors.result = result
        await pay(client)
    assert await stats(metrics) == ProcessorStats(
        requests=4,
        in_progress=0,
        success_rate=0.5,
        timeout_rate=0.25,
        approval_rate=0.5,
        p50_latency_ms=12,
        p95_latency_ms=20,
    )
    assert (await stats(metrics, "a")).requests == 0


async def test_payments_in_progress_are_counted(
    client: AsyncClient, processors: PretendProcessors, metrics: ProcessorMetrics
) -> None:
    all_started = asyncio.Event()
    may_finish = asyncio.Event()

    async def wait() -> None:
        if len(processors.calls) == 5:
            all_started.set()
        await may_finish.wait()

    processors.during_call = wait
    paying = [asyncio.create_task(pay(client)) for _ in range(5)]
    async with asyncio.timeout(5):
        await all_started.wait()
    assert (await stats(metrics)).in_progress == 5
    may_finish.set()
    await asyncio.gather(*paying)
    after = await stats(metrics)
    assert (after.in_progress, after.requests) == (0, 5)


async def test_repeating_a_payment_is_not_measured_again(
    client: AsyncClient, metrics: ProcessorMetrics
) -> None:
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    body = {"order_id": order.json()["id"], "card_profile_id": "NP-01"}
    headers = {"Idempotency-Key": f"key-{uuid4()}"}
    await asyncio.gather(
        *(client.post("/api/v1/payments", json=body, headers=headers) for _ in range(20))
    )
    assert (await stats(metrics)).requests == 1


async def test_only_recent_results_count() -> None:
    now = 1_000_000.0
    async with private_metrics(clock=lambda: now) as metrics:
        await metrics.finished("c", uuid4(), ChargeResult(ChargeOutcome.UNKNOWN, 1))
        now += 200
        await metrics.finished("c", uuid4(), APPROVED)
        assert (await stats(metrics)).success_rate == 0.5
        # The failure is now over 5 minutes old, and the approval is not.
        now += 101
        recent = await stats(metrics)
        assert (recent.requests, recent.success_rate) == (1, 1)


async def test_only_the_last_100_results_count(metrics: ProcessorMetrics) -> None:
    await metrics.finished("c", uuid4(), ChargeResult(ChargeOutcome.UNKNOWN, 1))
    await asyncio.gather(*(metrics.finished("c", uuid4(), APPROVED) for _ in range(100)))
    last = await stats(metrics)
    assert (last.requests, last.success_rate) == (100, 1)


async def test_attempts_that_never_finish_stop_counting() -> None:
    now = 1_000_000.0
    async with private_metrics(clock=lambda: now) as metrics:
        await metrics.started("c", uuid4())
        assert (await stats(metrics)).in_progress == 1
        now += 31
        assert (await stats(metrics)).in_progress == 0


@asynccontextmanager
async def silent_server() -> AsyncIterator[int]:
    """Accepts connections and never answers."""
    writers = []

    async def accept(_: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    try:
        yield server.sockets[0].getsockname()[1]
    finally:
        for writer in writers:
            writer.close()
        server.close()


@asynccontextmanager
async def stopped_server() -> AsyncIterator[int]:
    yield free_port()


@pytest.mark.parametrize("policy", [RoutingPolicy.ROUND_ROBIN, RoutingPolicy.WEIGHTED])
@pytest.mark.parametrize("broken_redis", [stopped_server, silent_server])
async def test_payments_work_without_redis(
    processors: PretendProcessors,
    broken_redis: Any,
    policy: RoutingPolicy,
    database_engine: Engine,
) -> None:
    app = create_app()
    async with (
        broken_redis() as port,
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
    ):
        redis = Redis(host="127.0.0.1", port=port)
        metrics = ProcessorMetrics(redis)
        app.state.processors = processors
        app.state.processor_metrics = metrics
        app.state.breakers = CircuitBreakers(redis)
        set_routing_policy(database_engine, policy)
        started = time.monotonic()
        payment = await pay(client)
        assert payment["status"] == "SUCCEEDED"
        # Three waits of 0.2 seconds at most, plus the payment itself.
        assert time.monotonic() - started < 1
        assert await metrics.read(["a"]) is None
        shown = await client.get("/api/v1/admin/processors/a/metrics", headers=ADMIN)
        assert shown.status_code == 503
        await redis.aclose()
