"""Settling UNKNOWN payments with real processors, and comparing the result with their ledgers."""

import asyncio
from collections.abc import AsyncIterator, Iterator
from typing import Any
from uuid import UUID

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, select, update
from sqlalchemy.orm import Session

from app.api.dependencies import payment_tools
from app.main import create_app
from app.models import ReconciliationJob
from app.services.reconciliation import reconcile
from tests.integration.end_to_end import app_using, check_against_ledgers, new_request, pay
from tests.integration.real_processor import RealProcessor, running

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, RealProcessor]]:
    folder = tmp_path_factory.mktemp("processors")
    processors = {id: RealProcessor(id, folder, latency_ms=30) for id in "abc"}
    with running(*processors.values()):
        yield processors


@pytest.fixture
def app(database_engine: Engine) -> FastAPI:
    return create_app()


@pytest.fixture
async def client(app: FastAPI, real: dict[str, RealProcessor]) -> AsyncIterator[AsyncClient]:
    async with app_using(real.values(), timeout_seconds=0.5, app=app) as client:
        yield client
    for processor in real.values():
        await processor.set_fault(None)


async def reconcile_all(app: FastAPI, engine: Engine, payment_ids: list[str]) -> None:
    """Three workers, each given every open job."""
    ids = [UUID(payment_id) for payment_id in payment_ids]
    still_open = (
        ReconciliationJob.payment_id.in_(ids),
        ReconciliationJob.status == "PENDING",
    )
    with Session(engine) as session:
        session.execute(
            update(ReconciliationJob)
            .where(*still_open)
            .values(next_attempt_at=ReconciliationJob.created_at)
        )
        session.commit()
        job_ids = session.scalars(select(ReconciliationJob.id).where(*still_open)).all()

    async def worker() -> None:
        for job_id in job_ids:
            async with app.state.sessions() as session:
                await reconcile(
                    session, payment_tools(app.state), job_id, late_charge_limit_seconds=600
                )

    await asyncio.gather(*(worker() for _ in range(3)))


@pytest.mark.parametrize(
    ("fault", "was_charged"),
    [
        ({"mode": "LOST_RESPONSE"}, True),
        ({"mode": "DELAYED_RESPONSE", "delay_ms": 700}, True),
        ({"mode": "TIMEOUT", "delay_ms": 700}, False),
        ({"mode": "SERVER_ERROR"}, False),
        ({"mode": "UNAVAILABLE"}, False),
    ],
)
async def test_every_unclear_fault_is_settled(
    app: FastAPI,
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    fault: dict[str, Any],
    was_charged: bool,
) -> None:
    for processor in real.values():
        await processor.set_fault(fault)
    requests = [await new_request(client) for _ in range(6)]
    responses = await asyncio.gather(*(pay(client, request) for request in requests))
    payments = [response.json() for response in responses]
    assert {payment["status"] for payment in payments} == {"UNKNOWN"}
    ids = [payment["payment_id"] for payment in payments]
    check_against_ledgers(database_engine, real.values(), ids)

    async def statuses() -> set[str]:
        return {(await client.get(f"/api/v1/payments/{id}")).json()["status"] for id in ids}

    # While the fault lasts, only payments that the processor has recorded can be settled.
    await reconcile_all(app, database_engine, ids)
    assert await statuses() == ({"SUCCEEDED"} if was_charged else {"UNKNOWN"})
    check_against_ledgers(database_engine, real.values(), ids)

    for processor in real.values():
        await processor.set_fault(None)
    await reconcile_all(app, database_engine, ids)
    assert await statuses() == {"SUCCEEDED"}
    check_against_ledgers(database_engine, real.values(), ids)


async def test_processor_is_down_while_we_ask(
    app: FastAPI, client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine
) -> None:
    """It charged, we never heard, and now we cannot reach it. The charge must not be lost."""
    processor = real["c"]
    await processor.set_fault({"mode": "LOST_RESPONSE"})
    payment = (await pay(client, await new_request(client, "NP-01"))).json()
    assert payment["status"] == "UNKNOWN"
    processor.stop()
    try:
        await reconcile_all(app, database_engine, [payment["payment_id"]])
        check_against_ledgers(database_engine, real.values(), [payment["payment_id"]])
        again = (await client.get(f"/api/v1/payments/{payment['payment_id']}")).json()
        assert again["status"] == "UNKNOWN"
    finally:
        processor.start()
        processor.wait_until_ready()
    await reconcile_all(app, database_engine, [payment["payment_id"]])
    settled = (await client.get(f"/api/v1/payments/{payment['payment_id']}")).json()
    assert settled["status"] == "SUCCEEDED"
    check_against_ledgers(database_engine, real.values(), [payment["payment_id"]])
