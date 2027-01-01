"""Every payment that becomes UNKNOWN leaves one job and one message behind, and no other does."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import OutboxEvent, Payment, PaymentAttempt, ReconciliationJob
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services import payment_status
from app.services.leases import mark_expired_attempts_unknown
from tests.integration.helpers import PretendProcessors, new_payment

pytestmark = pytest.mark.integration

TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT")
REFUSED = ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="OVERLOADED")


async def new_request(client: AsyncClient) -> dict[str, Any]:
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    return {
        "json": {"order_id": order.json()["id"], "card_profile_id": "US-01"},
        "headers": {"Idempotency-Key": f"key-{uuid4()}"},
    }


def follow_up(
    engine: Engine, payment: dict[str, Any]
) -> tuple[list[ReconciliationJob], list[OutboxEvent]]:
    payment_id = UUID(payment["payment_id"])
    with Session(engine, expire_on_commit=False) as session:
        jobs = session.scalars(
            select(ReconciliationJob).where(ReconciliationJob.payment_id == payment_id)
        ).all()
        messages = session.scalars(
            select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id)
        ).all()
        return list(jobs), list(messages)


async def test_unclear_answer_leaves_a_job_and_a_message(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    processors.results = {"a": REFUSED, "b": TIMED_OUT}
    request = await new_request(client)
    payment = (await client.post("/api/v1/payments", **request)).json()
    # Asking again about the same payment adds nothing.
    await client.post("/api/v1/payments", **request)

    [job], [message] = follow_up(database_engine, payment)
    # It is about the unclear attempt, not the one that refused.
    attempts = (await client.get(f"/api/v1/payments/{payment['payment_id']}/attempts")).json()
    assert str(job.attempt_id) == attempts[1]["attempt_id"]
    assert (job.status, job.retry_count, job.last_error) == ("PENDING", 0, None)
    assert job.next_attempt_at <= datetime.now(UTC) + timedelta(seconds=5)
    assert message.event_type == "RECONCILIATION_REQUESTED"
    assert message.payload == {"job_id": str(job.id)}
    assert (message.published_at, message.publish_attempts) == (None, 0)


async def test_expired_lease_leaves_a_job_and_a_message(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    async def crash() -> None:
        raise SystemError("power cut")

    processors.during_call = crash
    request = await new_request(client)
    with pytest.raises(SystemError):
        await client.post("/api/v1/payments", **request)
    payment = (await client.post("/api/v1/payments", **request)).json()
    assert follow_up(database_engine, payment) == ([], [])

    with Session(database_engine) as session:
        session.execute(
            update(PaymentAttempt)
            .where(PaymentAttempt.payment_id == UUID(payment["payment_id"]))
            .values(lease_expires_at=func.now() - timedelta(seconds=1))
        )
        session.commit()
    for _ in range(2):
        async with app.state.sessions() as worker:
            await mark_expired_attempts_unknown(worker)

    [job], [message] = follow_up(database_engine, payment)
    assert message.payload == {"job_id": str(job.id)}


@pytest.mark.parametrize(
    "result",
    [
        ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1"),
        ChargeResult(ChargeOutcome.DECLINED, 12, transaction_id="tx-1"),
        REFUSED,
    ],
)
async def test_clear_answers_leave_nothing(
    client: AsyncClient,
    processors: PretendProcessors,
    database_engine: Engine,
    result: ChargeResult,
) -> None:
    processors.result = result
    payment = (await client.post("/api/v1/payments", **await new_request(client))).json()
    assert payment["status"] in ("SUCCEEDED", "FAILED")
    assert follow_up(database_engine, payment) == ([], [])


async def test_all_or_nothing(
    client: AsyncClient,
    processors: PretendProcessors,
    database_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If the message cannot be saved, the payment does not become UNKNOWN either."""

    def broken(**_: Any) -> None:
        raise SystemError("power cut")

    monkeypatch.setattr(payment_status, "OutboxEvent", broken)
    processors.result = TIMED_OUT
    request = await new_request(client)
    with pytest.raises(SystemError):
        await client.post("/api/v1/payments", **request)

    with Session(database_engine) as session:
        payment = session.scalars(
            select(Payment).where(Payment.order_id == UUID(request["json"]["order_id"]))
        ).one()
        attempt = session.scalars(
            select(PaymentAttempt).where(PaymentAttempt.payment_id == payment.id)
        ).one()
        # Its lease will run out, and then it is found.
        assert (payment.status, attempt.status) == ("PROCESSING", "DISPATCHING")
        assert attempt.lease_expires_at is not None
    assert follow_up(database_engine, {"payment_id": str(payment.id)}) == ([], [])


def new_job(session: Session, **changes: Any) -> ReconciliationJob:
    payment = new_payment(session)
    attempt = PaymentAttempt(
        payment_id=payment.id,
        attempt_number=1,
        processor_id="c",
        processor_request_key=str(uuid4()),
        status="UNKNOWN",
    )
    session.add(attempt)
    session.flush()
    job = ReconciliationJob(
        **{"payment_id": payment.id, "attempt_id": attempt.id, "status": "PENDING", **changes}
    )
    session.add(job)
    session.flush()
    return job


def test_one_job_per_attempt(session: Session) -> None:
    job = new_job(session)
    session.add(ReconciliationJob(payment_id=job.payment_id, attempt_id=job.attempt_id))
    with pytest.raises(IntegrityError, match="uq_reconciliation_jobs_attempt_id"):
        session.flush()


@pytest.mark.parametrize(
    ("changes", "constraint"),
    [
        ({"status": "MAYBE"}, "status_known"),
        ({"retry_count": -1}, "retry_count_not_negative"),
        ({"status": "RUNNING"}, "lease_only_while_running"),
        (
            {"lease_owner": "worker-1", "lease_expires_at": datetime.now(UTC)},
            "lease_only_while_running",
        ),
    ],
)
def test_bad_jobs_are_refused(session: Session, changes: dict[str, Any], constraint: str) -> None:
    with pytest.raises(IntegrityError, match=f"ck_reconciliation_jobs_{constraint}"):
        new_job(session, **changes)
