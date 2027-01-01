from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

from redis.asyncio import Redis
from sqlalchemy import Engine, update
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.domain.routing import RoutingPolicy
from app.models import Order, Payment, RoutingSettings
from app.processors.adapter import Charge, ChargeOutcome, ChargeResult
from app.services.circuit_breaker import CircuitBreakers
from app.services.processor_metrics import ProcessorMetrics

ADMIN = {"X-Admin-Token": "test-only-backend-admin-token"}


def set_routing_policy(engine: Engine, policy: RoutingPolicy) -> None:
    """Also puts the weights back to the ones the migration sets."""
    with Session(engine) as session:
        session.execute(
            update(RoutingSettings).values(
                policy=policy,
                success_weight=0.4,
                approval_weight=0.2,
                latency_weight=0.2,
                cost_weight=0.1,
                load_weight=0.1,
            )
        )
        session.commit()


def new_order(session: Session) -> Order:
    order = Order(product_id="latte", quantity=1, amount_minor=500, currency="USD")
    session.add(order)
    session.flush()
    return order


def new_payment(session: Session, **changes: Any) -> Payment:
    values: dict[str, Any] = {
        "card_profile_id": "NP-01",
        "amount_minor": 500,
        "currency": "USD",
        **changes,
    }
    if "order_id" not in values:
        values["order_id"] = new_order(session).id
    payment = Payment(**values)
    session.add(payment)
    session.flush()
    return payment


@asynccontextmanager
async def private_redis() -> AsyncIterator[tuple[Redis, str]]:
    """Real Redis, with a prefix for its keys, so tests never mix with each other or your app."""
    prefix = f"test:{uuid4()}"
    redis = Redis.from_url(str(get_settings().redis_url))
    try:
        yield redis, prefix
        keys = [key async for key in redis.scan_iter(f"{prefix}:*")]
        if keys:
            await redis.delete(*keys)
    finally:
        await redis.aclose()


@asynccontextmanager
async def private_metrics(**changes: Any) -> AsyncIterator[ProcessorMetrics]:
    async with private_redis() as (redis, prefix):
        yield ProcessorMetrics(redis, prefix=prefix, **changes)


@asynccontextmanager
async def private_breakers(**changes: Any) -> AsyncIterator[CircuitBreakers]:
    async with private_redis() as (redis, prefix):
        yield CircuitBreakers(redis, prefix=prefix, **changes)


class PretendProcessors:
    """Stands in for the real processors. Approves everything unless told otherwise."""

    def __init__(self) -> None:
        self.result = ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1")
        # Different results for some processors, by ID.
        self.results: dict[str, ChargeResult] = {}
        self.calls: list[tuple[str, Charge]] = []
        # What they say about an earlier charge. None means that they have no record of it.
        self.recorded: ChargeResult | None = None
        self.look_ups: list[tuple[str, Charge]] = []
        self.during_look_up: Callable[[], Awaitable[None]] | None = None
        # Runs during the call, to look at or change things at that moment.
        self.during_call: Callable[[], Awaitable[None]] | None = None

    async def authorize(self, processor_id: str, charge: Charge) -> ChargeResult:
        self.calls.append((processor_id, charge))
        if self.during_call is not None:
            await self.during_call()
        return self.results.get(processor_id, self.result)

    async def look_up(self, processor_id: str, charge: Charge) -> ChargeResult | None:
        self.look_ups.append((processor_id, charge))
        if self.during_look_up is not None:
            await self.during_look_up()
        return self.recorded
