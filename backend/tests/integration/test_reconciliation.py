"""Finding out what happened to an UNKNOWN payment, with pretend processors."""

import asyncio
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, func, select, update
from sqlalchemy.orm import Session

from app.api.dependencies import payment_tools
from app.models import OutboxEvent, PaymentAttempt, ReconciliationJob
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.reconciliation import ReconciliationRules, reconcile
from tests.integration.helpers import ADMIN, PretendProcessors

pytestmark = pytest.mark.integration

APPROVED = ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-9")
DECLINED = ChargeResult(ChargeOutcome.DECLINED, 12, transaction_id="tx-9")
TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 3000, reason="TIMED_OUT")
LOOK_UP_FAILED = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="LOOK_UP_FAILED")


def refused(reason: str) -> ChargeResult:
    return ChargeResult(ChargeOutcome.NOT_CHARGED, 12, transaction_id="tx-9", reason=reason)


class Unclear:
    """A payment that A left UNKNOWN, and its follow-up job."""

    def __init__(
        self, app: FastAPI, client: AsyncClient, engine: Engine, payment: dict[str, Any]
    ) -> None:
        self.app, self.client, self.engine = app, client, engine
        self.id = UUID(payment["payment_id"])
        self.order_id = payment["order_id"]
        self.job_id = self.job().id

    def job(self) -> ReconciliationJob:
        """The first one."""
        with Session(self.engine, expire_on_commit=False) as session:
            return session.scalars(
                select(ReconciliationJob)
                .where(ReconciliationJob.payment_id == self.id)
                .order_by(ReconciliationJob.created_at)
            ).all()[0]

    async def get(self, page: str = "") -> Any:
        return (await self.client.get(f"/api/v1/payments/{self.id}{page}")).json()

    async def states(self) -> list[str]:
        return [event["new_state"] for event in await self.get("/events")]

    async def reconcile(self, **changes: Any) -> bool:
        """What a worker will do with a job."""
        async with self.app.state.sessions() as session:
            return await reconcile(
                session,
                payment_tools(self.app.state),
                self.job_id,
                ReconciliationRules(**changes),
            )

    def change(self, statement: Any) -> None:
        with Session(self.engine) as session:
            session.execute(statement)
            session.commit()

    def make_due(self) -> None:
        """Instead of waiting for the next check."""
        self.change(
            update(ReconciliationJob)
            .where(ReconciliationJob.id == self.job_id)
            .values(next_attempt_at=func.now())
        )

    def let_lease_expire(self) -> None:
        self.change(
            update(ReconciliationJob)
            .where(ReconciliationJob.id == self.job_id)
            .values(lease_expires_at=func.now() - timedelta(seconds=1))
        )

    def make_old(self) -> None:
        """Older than the 10 minutes in which we may still charge."""
        self.change(
            update(PaymentAttempt)
            .where(PaymentAttempt.payment_id == self.id)
            .values(started_at=func.now() - timedelta(minutes=11))
        )


@pytest.fixture
async def unclear(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> Unclear:
    processors.results["a"] = TIMED_OUT
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    response = await client.post(
        "/api/v1/payments",
        json={"order_id": order.json()["id"], "card_profile_id": "US-01"},
        headers={"Idempotency-Key": f"key-{uuid4()}"},
    )
    assert response.json()["status"] == "UNKNOWN"
    return Unclear(app, client, database_engine, response.json())


@pytest.mark.parametrize(
    ("recorded", "status", "attempt_status", "code", "order_status"),
    [
        (APPROVED, "SUCCEEDED", "SUCCEEDED", None, "PAID"),
        (DECLINED, "FAILED", "DECLINED", "CARD_DECLINED", "PAYMENT_FAILED"),
        (
            refused("PERMANENTLY_REFUSED"),
            "FAILED",
            "FAILED_NO_CHARGE",
            "PERMANENTLY_REFUSED",
            "PAYMENT_FAILED",
        ),
    ],
)
@pytest.mark.parametrize("old", [False, True])
async def test_processor_knows(
    unclear: Unclear,
    processors: PretendProcessors,
    recorded: ChargeResult,
    status: str,
    attempt_status: str,
    code: str | None,
    order_status: str,
    old: bool,
) -> None:
    """However old the payment is, an answer settles it."""
    if old:
        unclear.make_old()
    processors.recorded = recorded
    assert await unclear.reconcile()

    payment = await unclear.get()
    assert (payment["status"], payment["failure_code"]) == (status, code)
    order = await unclear.client.get(f"/api/v1/orders/{unclear.order_id}")
    assert order.json()["status"] == order_status
    [attempt] = await unclear.get("/attempts")
    assert (attempt["status"], attempt["failure_code"]) == (attempt_status, code)
    # Still how long the original call took.
    assert attempt["latency_ms"] == 3000
    assert await unclear.states() == ["PENDING", "PROCESSING", "UNKNOWN", "RECONCILING", status]
    job = unclear.job()
    assert (job.status, job.lease_owner) == ("RESOLVED", None)

    # It asked about the original charge, and sent nothing new.
    [(charged_at, charge)] = processors.calls
    assert processors.look_ups == [(charged_at, charge)]
    # A second message about the same job does nothing.
    assert not await unclear.reconcile()
    assert len(processors.look_ups) == 1


async def test_no_record_sends_the_same_charge_again(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    processors.results["a"] = APPROVED
    assert await unclear.reconcile()
    payment = await unclear.get()
    assert (payment["status"], payment["attempt_count"]) == ("SUCCEEDED", 1)
    first, second = processors.calls
    assert first == second


async def test_no_record_of_an_old_payment_charges_nobody(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    unclear.make_old()
    processors.results["a"] = APPROVED
    assert await unclear.reconcile()
    assert (await unclear.get())["status"] == "UNKNOWN"
    assert len(processors.calls) == 1
    assert unclear.job().last_error == "NO_RECORD"


@pytest.mark.parametrize(
    ("recorded", "sent_again", "reason"),
    [
        (LOOK_UP_FAILED, None, "LOOK_UP_FAILED"),
        (None, TIMED_OUT, "TIMED_OUT"),
        # This request never left, but the original one may have.
        (None, refused("COULD_NOT_CONNECT"), "COULD_NOT_CONNECT"),
    ],
)
async def test_still_unclear(
    unclear: Unclear,
    processors: PretendProcessors,
    recorded: ChargeResult | None,
    sent_again: ChargeResult | None,
    reason: str,
) -> None:
    processors.recorded = recorded
    if sent_again is not None:
        processors.results["a"] = sent_again
    assert await unclear.reconcile()
    payment = await unclear.get()
    assert (payment["status"], payment["attempt_count"]) == ("UNKNOWN", 1)
    assert {processor_id for processor_id, _ in processors.calls} == {"a"}
    job = unclear.job()
    assert (job.status, job.retry_count, job.last_error) == ("PENDING", 1, reason)
    assert job.lease_owner is None

    # Not before it is due.
    assert not await unclear.reconcile()
    unclear.make_due()
    processors.recorded = APPROVED
    assert await unclear.reconcile()
    assert (await unclear.get())["status"] == "SUCCEEDED"
    assert await unclear.states() == [
        "PENDING",
        "PROCESSING",
        *["UNKNOWN", "RECONCILING"] * 2,
        "SUCCEEDED",
    ]


@pytest.mark.parametrize("found_by", ["look_up", "sending again"])
async def test_confirmed_refusal_moves_to_another_processor(
    unclear: Unclear, processors: PretendProcessors, found_by: str
) -> None:
    if found_by == "look_up":
        processors.recorded = refused("OVERLOADED")
    else:
        processors.results["a"] = refused("OVERLOADED")
    assert await unclear.reconcile()
    payment = await unclear.get()
    assert (payment["status"], payment["processor"]) == ("SUCCEEDED", "Processor B")
    attempts = await unclear.get("/attempts")
    assert [attempt["status"] for attempt in attempts] == ["FAILED_NO_CHARGE", "SUCCEEDED"]
    assert unclear.job().status == "RESOLVED"
    assert await unclear.states() == [
        "PENDING",
        "PROCESSING",
        "UNKNOWN",
        "RECONCILING",
        "PROCESSING",
        "SUCCEEDED",
    ]


async def test_confirmed_refusal_of_an_old_payment_ends_it(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    unclear.make_old()
    processors.recorded = refused("OVERLOADED")
    assert await unclear.reconcile()
    payment = await unclear.get()
    assert (payment["status"], payment["failure_code"]) == ("FAILED", "OVERLOADED")
    assert len(processors.calls) == 1


async def test_next_processor_is_unclear_too(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    processors.recorded = refused("OVERLOADED")
    processors.results["b"] = TIMED_OUT
    assert await unclear.reconcile()
    payment = await unclear.get()
    assert (payment["status"], payment["attempt_count"]) == ("UNKNOWN", 2)
    with Session(unclear.engine) as session:
        jobs = session.scalars(
            select(ReconciliationJob.status)
            .where(ReconciliationJob.payment_id == unclear.id)
            .order_by(ReconciliationJob.created_at)
        ).all()
    assert jobs == ["RESOLVED", "PENDING"]


async def test_ten_workers_with_the_same_job(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    async def slow() -> None:
        await asyncio.sleep(0.1)

    processors.during_look_up = slow
    processors.recorded = APPROVED
    done = await asyncio.gather(*(unclear.reconcile() for _ in range(10)))
    assert done.count(True) == 1
    assert len(processors.look_ups) == 1
    assert (await unclear.get())["status"] == "SUCCEEDED"


async def test_everything_is_saved_before_asking(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    seen = []

    async def look() -> None:
        job = unclear.job()
        seen.append(((await unclear.get())["status"], job.status, job.lease_owner))

    processors.during_look_up = look
    processors.recorded = APPROVED
    await unclear.reconcile()
    assert seen == [("RECONCILING", "RUNNING", unclear.app.state.lease_terms.owner)]


async def test_worker_crashes_and_another_takes_over(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    async def crash() -> None:
        raise SystemError("power cut")

    processors.during_look_up = crash
    with pytest.raises(SystemError):
        await unclear.reconcile()
    processors.during_look_up = None
    processors.recorded = APPROVED
    assert (await unclear.get())["status"] == "RECONCILING"
    assert not await unclear.reconcile()

    unclear.let_lease_expire()
    assert await unclear.reconcile()
    assert (await unclear.get())["status"] == "SUCCEEDED"
    job = unclear.job()
    assert (job.status, job.retry_count, job.last_error) == ("RESOLVED", 1, "LEASE_EXPIRED")


@pytest.mark.parametrize("late", [DECLINED, LOOK_UP_FAILED, refused("OVERLOADED")])
@pytest.mark.parametrize("still_running", [False, True])
async def test_late_worker_changes_nothing(
    unclear: Unclear, processors: PretendProcessors, late: ChargeResult, still_running: bool
) -> None:
    """Its lease runs out while it waits, and another worker takes the job."""
    first_may_go_on, second_may_go_on = asyncio.Event(), asyncio.Event()
    second_is_asking = asyncio.Event()

    async def wait() -> None:
        if len(processors.look_ups) == 1:
            await first_may_go_on.wait()
            processors.recorded = late
        else:
            second_is_asking.set()
            await second_may_go_on.wait()
            processors.recorded = APPROVED

    processors.during_look_up = wait
    async with asyncio.timeout(10):
        first = asyncio.create_task(unclear.reconcile())
        while not processors.look_ups:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        unclear.let_lease_expire()
        second = asyncio.create_task(unclear.reconcile())
        await second_is_asking.wait()
        # The late one answers either before or after the second has finished.
        order = [first_may_go_on, second_may_go_on]
        tasks = [first, second]
        for index in (0, 1) if still_running else (1, 0):
            order[index].set()
            await tasks[index]

    payment = await unclear.get()
    assert (payment["status"], payment["attempt_count"]) == ("SUCCEEDED", 1)
    assert unclear.job().status == "RESOLVED"
    assert len(processors.calls) == 1


def waiting_messages(unclear: Unclear) -> list[tuple[dict[str, str], float]]:
    """What each message says, and how many seconds it still has to wait."""
    with Session(unclear.engine) as session:
        rows = session.execute(
            select(
                OutboxEvent.payload,
                func.extract("epoch", OutboxEvent.send_after - func.now()),
            )
            .where(OutboxEvent.aggregate_id == unclear.id)
            .order_by(OutboxEvent.created_at)
        ).all()
    return [(payload, float(seconds)) for payload, seconds in rows]


async def test_waits_longer_each_time_and_then_asks_a_person(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    processors.recorded = LOOK_UP_FAILED
    for check, wait in enumerate([30, 60, 120, 240, 480, 900, 900, 900], start=1):
        assert await unclear.reconcile()
        job = unclear.job()
        assert (job.status, job.retry_count) == ("PENDING", check)
        assert not (await unclear.get())["requires_manual_review"]
        message, seconds = waiting_messages(unclear)[-1]
        assert message == {"job_id": str(unclear.job_id)}
        assert wait * 0.9 - 5 < seconds <= wait * 1.1
        unclear.make_due()

    assert await unclear.reconcile()
    job = unclear.job()
    assert (job.status, job.retry_count, job.lease_owner) == ("MANUAL_REVIEW", 9, None)
    payment = await unclear.get()
    # Never FAILED, because we still do not know.
    assert (payment["status"], payment["requires_manual_review"]) == ("UNKNOWN", True)
    order = await unclear.client.get(f"/api/v1/orders/{unclear.order_id}")
    assert order.json()["status"] == "PENDING_PAYMENT"
    # The first message, and one for each of the 8 waits. Nothing more happens by itself.
    assert len(waiting_messages(unclear)) == 9
    unclear.make_due()
    assert not await unclear.reconcile()


async def test_job_that_keeps_crashing_workers_ends_with_a_person(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    async def crash() -> None:
        raise SystemError("power cut")

    processors.during_look_up = crash
    for _ in range(3):
        with pytest.raises(SystemError):
            await unclear.reconcile(max_checks=3)
        unclear.let_lease_expire()
    assert not await unclear.reconcile(max_checks=3)
    job = unclear.job()
    assert (job.status, job.retry_count, job.last_error) == ("MANUAL_REVIEW", 3, "LEASE_EXPIRED")
    payment = await unclear.get()
    assert (payment["status"], payment["requires_manual_review"]) == ("UNKNOWN", True)
    assert len(processors.look_ups) == 3


async def test_a_person_starts_it_again(unclear: Unclear, processors: PretendProcessors) -> None:
    url = "/api/v1/admin/reconciliation"
    processors.recorded = LOOK_UP_FAILED
    await unclear.reconcile(max_checks=1)

    async def listed(status: str) -> list[dict[str, Any]]:
        response = await unclear.client.get(url, headers=ADMIN, params={"status": status})
        return [job for job in response.json() if job["id"] == str(unclear.job_id)]

    [job] = await listed("MANUAL_REVIEW")
    assert (job["payment_id"], job["last_error"]) == (str(unclear.id), "LOOK_UP_FAILED")
    assert await listed("RESOLVED") == []

    retry = f"{url}/{unclear.job_id}/retry"
    response = await unclear.client.post(retry, headers=ADMIN)
    assert response.status_code == 202
    assert (response.json()["status"], response.json()["retry_count"]) == ("PENDING", 0)
    assert waiting_messages(unclear)[-1][1] <= 0

    processors.recorded = APPROVED
    assert await unclear.reconcile()
    payment = await unclear.get()
    assert (payment["status"], payment["requires_manual_review"]) == ("SUCCEEDED", False)
    assert len(await listed("RESOLVED")) == 1
    # It is settled, so there is nothing left to start.
    assert (await unclear.client.post(retry, headers=ADMIN)).status_code == 409
    missing = await unclear.client.post(f"{url}/{uuid4()}/retry", headers=ADMIN)
    assert missing.status_code == 404


async def test_a_person_cannot_interrupt_a_running_check(
    unclear: Unclear, processors: PretendProcessors
) -> None:
    answers = []

    async def press_retry() -> None:
        url = f"/api/v1/admin/reconciliation/{unclear.job_id}/retry"
        answers.append((await unclear.client.post(url, headers=ADMIN)).status_code)

    processors.during_look_up = press_retry
    processors.recorded = APPROVED
    assert await unclear.reconcile()
    assert answers == [409]
    assert unclear.job().status == "RESOLVED"
