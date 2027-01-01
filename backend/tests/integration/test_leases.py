"""Telling a crashed payment from a running one, without ever assuming it was not charged."""

import asyncio
from collections import Counter
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, func, select, update
from sqlalchemy.orm import Session

from app.models import PaymentAttempt
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.leases import mark_expired_attempts_unknown
from tests.integration.helpers import PretendProcessors

pytestmark = pytest.mark.integration

APPROVED = ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1")
REFUSED = ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="OVERLOADED")


async def new_request(client: AsyncClient) -> dict[str, Any]:
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    return {
        "json": {"order_id": order.json()["id"], "card_profile_id": "US-01"},
        "headers": {"Idempotency-Key": f"key-{uuid4()}"},
    }


async def crash() -> None:
    raise SystemError("power cut")


async def crashed_payment(
    client: AsyncClient, processors: PretendProcessors
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The request, and the payment it left behind."""
    request = await new_request(client)
    processors.during_call = crash
    with pytest.raises(SystemError):
        await client.post("/api/v1/payments", **request)
    processors.during_call = None
    payment: dict[str, Any] = (await client.post("/api/v1/payments", **request)).json()
    assert payment["status"] == "PROCESSING"
    return request, payment


def last_attempt(processors: PretendProcessors) -> Any:
    return PaymentAttempt.processor_request_key == processors.calls[-1][1].request_key


def let_lease_expire(engine: Engine, processors: PretendProcessors) -> None:
    """Instead of waiting 30 seconds."""
    with Session(engine) as session:
        session.execute(
            update(PaymentAttempt)
            .where(last_attempt(processors))
            .values(lease_expires_at=func.now() - timedelta(seconds=1))
        )
        session.commit()


async def mark_expired(app: FastAPI) -> list[UUID]:
    """What the worker in Milestone 6 will run."""
    async with app.state.sessions() as session:
        return await mark_expired_attempts_unknown(session)


async def test_lease_exists_only_during_the_call(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    def lease() -> tuple[str | None, float | None]:
        with Session(database_engine) as session:
            owner, seconds = session.execute(
                select(
                    PaymentAttempt.lease_owner,
                    func.extract("epoch", PaymentAttempt.lease_expires_at - func.now()),
                ).where(last_attempt(processors))
            ).one()
            return owner, seconds

    seen = []

    async def look() -> None:
        seen.append(lease())

    processors.during_call = look
    await client.post("/api/v1/payments", **await new_request(client))
    [(owner, seconds)] = seen
    assert owner == app.state.lease_terms.owner
    assert seconds is not None and 25 < seconds <= 30
    assert lease() == (None, None)


async def test_running_payment_is_left_alone(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors
) -> None:
    marked: list[UUID] = []

    async def look() -> None:
        marked.extend(await mark_expired(app))

    processors.during_call = look
    payment = (await client.post("/api/v1/payments", **await new_request(client))).json()
    assert payment["status"] == "SUCCEEDED"
    assert UUID(payment["payment_id"]) not in marked


async def test_crashed_payment_becomes_unknown_and_is_never_charged_again(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    request, payment = await crashed_payment(client, processors)
    payment_id = UUID(payment["payment_id"])
    assert payment_id not in await mark_expired(app)

    let_lease_expire(database_engine, processors)
    assert payment_id in await mark_expired(app)
    assert payment_id not in await mark_expired(app)

    again = (await client.post("/api/v1/payments", **request)).json()
    assert (again["status"], again["attempt_count"]) == ("UNKNOWN", 1)
    assert len(processors.calls) == 1

    [attempt] = (await client.get(f"/api/v1/payments/{payment_id}/attempts")).json()
    assert (attempt["status"], attempt["failure_code"]) == ("UNKNOWN", "LEASE_EXPIRED")
    assert attempt["failure_category"] == "AMBIGUOUS"
    event = (await client.get(f"/api/v1/payments/{payment_id}/events")).json()[-1]
    assert (event["previous_state"], event["new_state"]) == ("PROCESSING", "UNKNOWN")
    assert event["metadata"] == {
        "processor_id": "a",
        "reason": "LEASE_EXPIRED",
        "lease_owner": app.state.lease_terms.owner,
    }


async def test_ten_workers_mark_each_payment_once(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    ids = set()
    for _ in range(5):
        _, payment = await crashed_payment(client, processors)
        let_lease_expire(database_engine, processors)
        ids.add(UUID(payment["payment_id"]))
    marked = Counter(
        payment_id
        for found in await asyncio.gather(*(mark_expired(app) for _ in range(10)))
        for payment_id in found
    )
    assert {payment_id: marked[payment_id] for payment_id in ids} == dict.fromkeys(ids, 1)
    for payment_id in ids:
        events = (await client.get(f"/api/v1/payments/{payment_id}/events")).json()
        assert [event["new_state"] for event in events] == ["PENDING", "PROCESSING", "UNKNOWN"]


@pytest.mark.parametrize("result", [APPROVED, REFUSED])
async def test_answer_after_the_payment_became_unknown_changes_nothing(
    app: FastAPI,
    client: AsyncClient,
    processors: PretendProcessors,
    database_engine: Engine,
    result: ChargeResult,
) -> None:
    async def too_slow() -> None:
        let_lease_expire(database_engine, processors)
        await mark_expired(app)

    processors.result = result
    processors.during_call = too_slow
    payment = (await client.post("/api/v1/payments", **await new_request(client))).json()
    assert (payment["status"], payment["attempt_count"]) == ("UNKNOWN", 1)
    assert len(processors.calls) == 1


async def test_slow_answer_counts_if_nobody_acted_on_the_lease(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    async def slow() -> None:
        let_lease_expire(database_engine, processors)

    processors.during_call = slow
    payment = (await client.post("/api/v1/payments", **await new_request(client))).json()
    assert payment["status"] == "SUCCEEDED"


async def test_attempt_that_is_being_saved_is_left_alone(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    """The slow backend is saving its result at this very moment."""
    _, payment = await crashed_payment(client, processors)
    let_lease_expire(database_engine, processors)
    with Session(database_engine) as slow_backend:
        slow_backend.execute(
            select(PaymentAttempt).where(last_attempt(processors)).with_for_update()
        )
        async with asyncio.timeout(5):
            assert UUID(payment["payment_id"]) not in await mark_expired(app)


async def test_crash_during_the_second_attempt(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    async def crash_second() -> None:
        if len(processors.calls) == 2:
            await crash()

    processors.results["a"] = REFUSED
    processors.during_call = crash_second
    request = await new_request(client)
    with pytest.raises(SystemError):
        await client.post("/api/v1/payments", **request)
    let_lease_expire(database_engine, processors)
    await mark_expired(app)
    payment = (await client.post("/api/v1/payments", **request)).json()
    assert (payment["status"], payment["attempt_count"]) == ("UNKNOWN", 2)
    url = f"/api/v1/payments/{payment['payment_id']}/attempts"
    attempts = (await client.get(url)).json()
    assert [attempt["status"] for attempt in attempts] == ["FAILED_NO_CHARGE", "UNKNOWN"]
