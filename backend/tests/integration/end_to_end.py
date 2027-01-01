"""Shared by the tests that run the whole path: our API, our database and real processors."""

from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

from httpx import ASGITransport, AsyncClient, Response
from redis.asyncio import Redis
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from app.main import create_app
from app.models import Payment, PaymentAttempt
from app.processors.adapter import HttpProcessorAdapter
from app.services.circuit_breaker import CircuitBreakers
from app.services.processor_metrics import ProcessorMetrics
from tests.integration.helpers import private_breakers, private_metrics
from tests.integration.real_processor import RealProcessor

Request = dict[str, Any]


@asynccontextmanager
async def app_using(
    processors: Iterable[RealProcessor],
    timeout_seconds: float,
    redis: Redis | None = None,
) -> AsyncIterator[AsyncClient]:
    """Calls our real app, with these processors and, if given, this Redis."""
    app = create_app()
    adapter = HttpProcessorAdapter(
        {processor.id: processor.url for processor in processors},
        connect_timeout_seconds=1,
        total_timeout_seconds=timeout_seconds,
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
        private_metrics() as metrics,
        private_breakers() as breakers,
    ):
        app.state.processors = adapter
        app.state.processor_metrics = metrics if redis is None else ProcessorMetrics(redis)
        app.state.breakers = breakers if redis is None else CircuitBreakers(redis)
        yield client
    await adapter.aclose()


async def new_request(client: AsyncClient, card: str = "US-01") -> Request:
    """Places an order. Returns what to send to pay for it."""
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    return {
        "json": {"order_id": order.json()["id"], "card_profile_id": card},
        "headers": {"Idempotency-Key": f"key-{uuid4()}"},
    }


async def pay(client: AsyncClient, request: Request) -> Response:
    return await client.post("/api/v1/payments", **request)


def check_against_ledgers(
    engine: Engine, processors: Iterable[RealProcessor], payment_ids: Iterable[str]
) -> None:
    """The most important check: does what we believe match what really happened?"""
    ledgers = {processor.id: processor.ledger() for processor in processors}
    with Session(engine) as session:
        for payment_id in payment_ids:
            payment = session.get(Payment, UUID(payment_id))
            assert payment is not None
            attempts = session.scalars(
                select(PaymentAttempt).where(PaymentAttempt.payment_id == payment.id)
            ).all()
            outcomes = [
                ledgers[attempt.processor_id].get(attempt.processor_request_key)
                for attempt in attempts
            ]
            charges = outcomes.count("APPROVED")
            if payment.status == "SUCCEEDED":
                assert charges == 1
            elif payment.status == "FAILED":
                assert charges == 0, "we said FAILED, but the customer paid"
            else:
                assert payment.status == "UNKNOWN"
                assert charges <= 1

        # Nothing was charged that we have no record of.
        for processor_id, ledger in ledgers.items():
            known = session.scalars(
                select(PaymentAttempt.processor_request_key).where(
                    PaymentAttempt.processor_id == processor_id
                )
            ).all()
            assert set(ledger) <= set(known)
