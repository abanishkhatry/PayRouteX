"""Finding work that was forgotten after a crash."""

import asyncio
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, delete, func, select, update
from sqlalchemy.orm import Session

from app.api.dependencies import payment_tools
from app.models import OutboxEvent, Payment, PaymentAttempt, ReconciliationJob
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services import recovery
from app.services.reconciliation import ReconciliationRules, reconcile
from app.services.recovery import RecoveryRules, sweep
from tests.integration.helpers import PretendProcessors

pytestmark = pytest.mark.integration

APPROVED = ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1")
TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT")


class Shop:
    def __init__(
        self, app: FastAPI, client: AsyncClient, engine: Engine, processors: PretendProcessors
    ) -> None:
        self.app, self.client, self.engine, self.processors = app, client, engine, processors

    async def sweep(self) -> None:
        # Other tests may have left something behind too, so continue until all is found.
        while await sweep(self.app.state.sessions, payment_tools(self.app.state), RecoveryRules()):
            pass

    async def new_request(self) -> dict[str, Any]:
        order = await self.client.post(
            "/api/v1/orders", json={"product_id": "latte", "quantity": 1}
        )
        return {
            "json": {"order_id": order.json()["id"], "card_profile_id": "US-01"},
            "headers": {"Idempotency-Key": f"key-{uuid4()}"},
        }

    async def unclear(self) -> UUID:
        self.processors.result = TIMED_OUT
        response = await self.client.post("/api/v1/payments", **await self.new_request())
        self.processors.result = APPROVED
        assert response.json()["status"] == "UNKNOWN"
        return UUID(response.json()["payment_id"])

    async def get(self, id: UUID, page: str = "") -> Any:
        return (await self.client.get(f"/api/v1/payments/{id}{page}")).json()

    def change(self, *statements: Any) -> None:
        with Session(self.engine) as session:
            for statement in statements:
                session.execute(statement)
            session.commit()

    def jobs(self, payment_id: UUID) -> list[ReconciliationJob]:
        with Session(self.engine, expire_on_commit=False) as session:
            return list(
                session.scalars(
                    select(ReconciliationJob).where(ReconciliationJob.payment_id == payment_id)
                )
            )

    def messages(self, payment_id: UUID) -> int:
        with Session(self.engine) as session:
            return session.scalars(
                select(func.count())
                .select_from(OutboxEvent)
                .where(OutboxEvent.aggregate_id == payment_id)
            ).one()

    def age_job(self, payment_id: UUID, **changes: Any) -> None:
        """As if its message was sent a minute ago and then lost."""
        ago = func.now() - timedelta(minutes=1)
        self.change(
            update(OutboxEvent)
            .where(OutboxEvent.aggregate_id == payment_id)
            .values(published_at=ago),
            update(ReconciliationJob)
            .where(ReconciliationJob.payment_id == payment_id)
            .values({"next_attempt_at": ago, "updated_at": ago, **changes}),
        )

    def charges(self, attempt_id: str) -> int:
        return [charge.request_key for _, charge in self.processors.calls].count(attempt_id)


@pytest.fixture
def shop(
    app: FastAPI, client: AsyncClient, database_engine: Engine, processors: PretendProcessors
) -> Shop:
    return Shop(app, client, database_engine, processors)


async def test_unclear_payment_without_a_job_gets_one(shop: Shop) -> None:
    payment_id = await shop.unclear()
    shop.change(
        delete(ReconciliationJob).where(ReconciliationJob.payment_id == payment_id),
        delete(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id),
    )
    await asyncio.gather(*(shop.sweep() for _ in range(5)))
    [job] = shop.jobs(payment_id)
    assert job.status == "PENDING"
    assert shop.messages(payment_id) == 1
    assert (await shop.get(payment_id))["status"] == "UNKNOWN"


async def test_lost_message_is_sent_again_once(shop: Shop) -> None:
    payment_id = await shop.unclear()
    shop.age_job(payment_id)
    await asyncio.gather(*(shop.sweep() for _ in range(5)))
    assert shop.messages(payment_id) == 2
    # That one is still waiting, for example because RabbitMQ is down. No need for more.
    shop.change(
        update(ReconciliationJob)
        .where(ReconciliationJob.payment_id == payment_id)
        .values(updated_at=func.now() - timedelta(minutes=5))
    )
    await shop.sweep()
    assert shop.messages(payment_id) == 2


async def test_jobs_that_are_fine_are_left_alone(shop: Shop) -> None:
    just_sent, not_due, settled, with_a_person = [await shop.unclear() for _ in range(4)]
    shop.age_job(just_sent, next_attempt_at=func.now())
    shop.age_job(not_due, next_attempt_at=func.now() + timedelta(minutes=5))
    shop.age_job(settled, status="RESOLVED")
    shop.age_job(with_a_person, status="MANUAL_REVIEW")
    await shop.sweep()
    for payment_id in (just_sent, not_due, settled, with_a_person):
        assert shop.messages(payment_id) == 1


async def test_job_of_a_crashed_worker_is_finished_by_another(shop: Shop) -> None:
    payment_id = await shop.unclear()
    [job] = shop.jobs(payment_id)

    async def work() -> bool:
        async with shop.app.state.sessions() as session:
            tools = payment_tools(shop.app.state)
            return await reconcile(session, tools, job.id, ReconciliationRules())

    async def crash() -> None:
        raise SystemError("power cut")

    shop.processors.during_look_up = crash
    with pytest.raises(SystemError):
        await work()
    shop.processors.during_look_up = None
    shop.processors.recorded = APPROVED

    # Still within its lease, so it may only be slow.
    shop.age_job(payment_id)
    await shop.sweep()
    assert shop.messages(payment_id) == 1

    shop.age_job(payment_id, lease_expires_at=func.now())
    await shop.sweep()
    assert shop.messages(payment_id) == 2
    assert await work()
    assert (await shop.get(payment_id))["status"] == "SUCCEEDED"


async def test_crash_during_a_charge_is_found(shop: Shop) -> None:
    async def crash() -> None:
        raise SystemError("power cut")

    shop.processors.during_call = crash
    request = await shop.new_request()
    with pytest.raises(SystemError):
        await shop.client.post("/api/v1/payments", **request)
    shop.processors.during_call = None
    payment = (await shop.client.post("/api/v1/payments", **request)).json()
    payment_id = UUID(payment["payment_id"])
    await shop.sweep()
    assert (await shop.get(payment_id))["status"] == "PROCESSING"

    shop.change(
        update(PaymentAttempt)
        .where(PaymentAttempt.payment_id == payment_id)
        .values(lease_expires_at=func.now())
    )
    await shop.sweep()
    assert (await shop.get(payment_id))["status"] == "UNKNOWN"
    assert len(shop.jobs(payment_id)) == shop.messages(payment_id) == 1


async def never_started(shop: Shop, monkeypatch: pytest.MonkeyPatch, age: timedelta) -> UUID:
    """A payment whose backend crashed after saving it, before calling anyone."""

    async def crash(*_: Any) -> None:
        raise SystemError("power cut")

    request = await shop.new_request()
    with monkeypatch.context() as patch:
        patch.setattr("app.services.execution.execute_payment", crash)
        with pytest.raises(SystemError):
            await shop.client.post("/api/v1/payments", **request)
    order_id = UUID(request["json"]["order_id"])
    shop.change(
        update(Payment).where(Payment.order_id == order_id).values(created_at=func.now() - age)
    )
    with Session(shop.engine) as session:
        return session.scalars(select(Payment.id).where(Payment.order_id == order_id)).one()


async def test_payment_that_never_started_is_charged_once(
    shop: Shop, monkeypatch: pytest.MonkeyPatch
) -> None:
    payment_id = await never_started(shop, monkeypatch, timedelta(minutes=2))
    await asyncio.gather(*(shop.sweep() for _ in range(5)))
    payment = await shop.get(payment_id)
    assert (payment["status"], payment["attempt_count"]) == ("SUCCEEDED", 1)
    [attempt] = await shop.get(payment_id, "/attempts")
    assert shop.charges(attempt["attempt_id"]) == 1


async def test_old_payment_that_never_started_fails_without_a_charge(
    shop: Shop, monkeypatch: pytest.MonkeyPatch
) -> None:
    payment_id = await never_started(shop, monkeypatch, timedelta(minutes=11))
    await asyncio.gather(*(shop.sweep() for _ in range(5)))
    payment = await shop.get(payment_id)
    assert (payment["status"], payment["failure_code"]) == ("FAILED", "NEVER_STARTED")
    assert payment["attempt_count"] == 0
    order = await shop.client.get(f"/api/v1/orders/{payment['order_id']}")
    assert order.json()["status"] == "PAYMENT_FAILED"


async def test_payment_that_has_just_been_created_is_left_alone(
    shop: Shop, monkeypatch: pytest.MonkeyPatch
) -> None:
    payment_id = await never_started(shop, monkeypatch, timedelta(seconds=5))
    await shop.sweep()
    assert (await shop.get(payment_id))["status"] == "PENDING"


async def test_one_broken_search_does_not_stop_the_others(
    shop: Shop, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_: Any) -> int:
        raise OSError("something is wrong")

    monkeypatch.setattr(recovery, "mark_expired_attempts_unknown", broken)
    monkeypatch.setattr(recovery, "create_missing_jobs", broken)
    payment_id = await never_started(shop, monkeypatch, timedelta(minutes=11))
    await shop.sweep()
    assert (await shop.get(payment_id))["status"] == "FAILED"


async def test_one_broken_payment_does_not_stop_the_others(
    shop: Shop, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken, fine = [
        await never_started(shop, monkeypatch, timedelta(minutes=age)) for age in (12, 11)
    ]
    give_up = recovery._give_up

    async def sometimes(session: Any, payment_id: UUID) -> None:
        if payment_id == broken:
            raise OSError("something is wrong")
        await give_up(session, payment_id)

    monkeypatch.setattr(recovery, "_give_up", sometimes)
    await shop.sweep()
    assert (await shop.get(broken))["status"] == "PENDING"
    assert (await shop.get(fine))["status"] == "FAILED"
