"""Shared by the tests that run the whole path: our API, our database and real processors."""

from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient, Response
from redis.asyncio import Redis
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from app.main import create_app
from app.models import (
    Order,
    OutboxEvent,
    Payment,
    PaymentAttempt,
    PaymentEvent,
    ReconciliationJob,
    RoutingDecision,
)
from app.processors.adapter import HttpProcessorAdapter
from app.services.circuit_breaker import BreakerRules, CircuitBreakers
from app.services.processor_metrics import ProcessorMetrics
from tests.integration.helpers import private_breakers, private_metrics
from tests.integration.real_processor import RealProcessor

Request = dict[str, Any]


@asynccontextmanager
async def app_using(
    processors: Iterable[RealProcessor],
    timeout_seconds: float,
    redis: Redis | None = None,
    *,
    app: FastAPI | None = None,
    breaker_rules: BreakerRules | None = None,
) -> AsyncIterator[AsyncClient]:
    """Calls our real app, with these processors and, if given, this Redis."""
    app = app or create_app()
    adapter = HttpProcessorAdapter(
        {processor.id: processor.url for processor in processors},
        connect_timeout_seconds=1,
        total_timeout_seconds=timeout_seconds,
    )
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
        private_metrics() as metrics,
        private_breakers(rules=breaker_rules) as breakers,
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
                select(PaymentAttempt)
                .where(PaymentAttempt.payment_id == payment.id)
                .order_by(PaymentAttempt.attempt_number)
            ).all()
            outcomes = [
                ledgers[attempt.processor_id].get(attempt.processor_request_key)
                for attempt in attempts
            ]
            charges = outcomes.count("APPROVED")
            if payment.status == "SUCCEEDED":
                assert charges == 1, f"we said SUCCEEDED, but there are {charges} charges"
                assert outcomes[-1] == "APPROVED"
            elif payment.status == "FAILED":
                assert charges == 0, "we said FAILED, but the customer paid"
            else:
                assert payment.status == "UNKNOWN"
                assert charges <= 1, "the customer paid twice"
            _check_attempts(payment, attempts)
            _check_history(session, payment, attempts)

        # Nothing was charged that we have no record of.
        for processor_id, ledger in ledgers.items():
            known = session.scalars(
                select(PaymentAttempt.processor_request_key).where(
                    PaymentAttempt.processor_id == processor_id
                )
            ).all()
            assert set(ledger) <= set(known)


def _check_attempts(payment: Payment, attempts: Sequence[PaymentAttempt]) -> None:
    statuses = [attempt.status for attempt in attempts]
    assert set(statuses[:-1]) <= {"FAILED_NO_CHARGE"}, "we tried again when it was not safe"
    last: dict[str, list[str | None]] = {
        "SUCCEEDED": ["SUCCEEDED"],
        "UNKNOWN": ["UNKNOWN"],
        # No attempt at all means that no processor could be used.
        "FAILED": ["DECLINED", "FAILED_NO_CHARGE", None],
    }
    assert (statuses[-1] if statuses else None) in last[payment.status]
    asked = [attempt.processor_id for attempt in attempts]
    assert len(set(asked)) == len(asked) <= 3, "a processor was asked twice"
    assert [attempt.attempt_number for attempt in attempts] == list(range(1, len(attempts) + 1))


def _check_history(session: Session, payment: Payment, attempts: Sequence[PaymentAttempt]) -> None:
    """What we saved about the payment tells the whole story, with no gaps."""
    events = session.scalars(
        select(PaymentEvent).where(PaymentEvent.payment_id == payment.id).order_by(PaymentEvent.id)
    ).all()
    states = [event.new_state for event in events]
    assert [event.previous_state for event in events] == [None, *states[:-1]]
    assert (states[0], states[-1]) == ("PENDING", payment.status)
    assert len(events) == payment.version, "a change was not written down"

    decisions = session.scalars(
        select(RoutingDecision.selected_processor_id)
        .where(RoutingDecision.payment_id == payment.id)
        .order_by(RoutingDecision.created_at)
    ).all()
    # The last decision may be that nobody was left.
    asked = [attempt.processor_id for attempt in attempts]
    assert decisions in (asked, [*asked, None])

    order = session.get_one(Order, payment.order_id)
    expected = {"SUCCEEDED": "PAID", "FAILED": "PAYMENT_FAILED", "UNKNOWN": "PENDING_PAYMENT"}
    assert order.status == expected[payment.status]

    # Every attempt that was ever unclear has one job, which is open for as long as it is unclear.
    was_unclear = [
        event.attempt_id
        for event in events
        if (event.previous_state, event.new_state) == ("PROCESSING", "UNKNOWN")
    ]
    jobs = session.scalars(
        select(ReconciliationJob)
        .where(ReconciliationJob.payment_id == payment.id)
        .order_by(ReconciliationJob.created_at)
    ).all()
    assert [job.attempt_id for job in jobs] == was_unclear
    still_open = [job.attempt_id for job in jobs if job.status != "RESOLVED"]
    assert still_open == [attempt.id for attempt in attempts if attempt.status == "UNKNOWN"]
    messages = session.scalars(
        select(OutboxEvent.payload)
        .where(OutboxEvent.aggregate_id == payment.id)
        .order_by(OutboxEvent.created_at)
    ).all()
    # One when it became unclear, and one for each further check.
    assert {message["job_id"] for message in messages} == {str(job.id) for job in jobs}
    assert len(messages) >= len(jobs)
