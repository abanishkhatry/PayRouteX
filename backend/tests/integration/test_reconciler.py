"""The worker that settles UNKNOWN payments, with a real RabbitMQ and pretend processors."""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from aio_pika.abc import AbstractChannel, AbstractQueue
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from sqlalchemy.orm import Session

from app.api.dependencies import payment_tools
from app.core.config import get_settings
from app.messaging.broker import BadMessageError, MessageHandler
from app.messaging.rabbitmq import RabbitMQReceiver, RabbitMQSender
from app.models import ReconciliationJob
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.outbox import send_waiting_messages
from app.services.reconciliation import ReconciliationRules
from app.startup import Resources
from app.workers.reconciler import job_handler
from tests.integration.helpers import PretendProcessors
from tests.integration.rabbitmq import arrived, rabbitmq_relay

pytestmark = pytest.mark.integration

APPROVED = ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1")
TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT")


async def until(condition: Callable[[], Any]) -> None:
    async with asyncio.timeout(10):
        while not condition():  # noqa: ASYNC110
            await asyncio.sleep(0.01)


@asynccontextmanager
async def receiving(
    queue: str, handle: MessageHandler, *, at_once: int = 10, url: str | None = None
) -> AsyncIterator[asyncio.Event]:
    """Stops it politely at the end, or earlier if the test sets the event."""
    receiver = RabbitMQReceiver(
        url or str(get_settings().rabbitmq_url),
        queue,
        handle,
        at_once=at_once,
        timeout_seconds=5,
        retry_seconds=0.01,
    )
    stop = asyncio.Event()
    running = asyncio.create_task(receiver.run(stop, on_alive=lambda: None))
    yield stop
    stop.set()
    async with asyncio.timeout(10):
        await running


@pytest.fixture
def handle(app: FastAPI, async_engine: AsyncEngine) -> MessageHandler:
    """What the real program does with a message."""
    resources = Resources(
        engine=async_engine,
        sessions=app.state.sessions,
        # Only the API uses this one directly.
        redis=None,  # type: ignore[arg-type]
        tools=payment_tools(app.state),
    )
    return job_handler(resources, ReconciliationRules())


async def unclear_payment(client: AsyncClient, processors: PretendProcessors) -> UUID:
    processors.result = TIMED_OUT
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    response = await client.post(
        "/api/v1/payments",
        json={"order_id": order.json()["id"], "card_profile_id": "US-01"},
        headers={"Idempotency-Key": f"key-{uuid4()}"},
    )
    assert response.json()["status"] == "UNKNOWN"
    return UUID(response.json()["payment_id"])


def job_of(engine: Engine, payment_id: UUID) -> ReconciliationJob:
    with Session(engine, expire_on_commit=False) as session:
        return session.scalars(
            select(ReconciliationJob).where(ReconciliationJob.payment_id == payment_id)
        ).one()


async def test_payment_settles_by_itself(
    client: AsyncClient,
    processors: PretendProcessors,
    database_engine: Engine,
    async_engine: AsyncEngine,
    sender: RabbitMQSender,
    queue: AbstractQueue,
    handle: MessageHandler,
) -> None:
    """The whole path: unclear answer, saved message, publisher, RabbitMQ, worker."""
    ids = [await unclear_payment(client, processors) for _ in range(5)]
    processors.recorded = APPROVED
    async with receiving(queue.name, handle):
        async with async_sessionmaker(async_engine)() as session:
            assert await send_waiting_messages(session, sender) == 5
        await until(lambda: all(job_of(database_engine, id).status == "RESOLVED" for id in ids))
    for id in ids:
        payment = (await client.get(f"/api/v1/payments/{id}")).json()
        assert payment["status"] == "SUCCEEDED"
    assert await arrived(queue) == []


async def test_repeated_messages_do_nothing(
    client: AsyncClient,
    processors: PretendProcessors,
    database_engine: Engine,
    sender: RabbitMQSender,
    queue: AbstractQueue,
    handle: MessageHandler,
) -> None:
    payment_id = await unclear_payment(client, processors)
    processors.recorded = APPROVED
    job_id = str(job_of(database_engine, payment_id).id)
    handled = 0

    async def counting(body: bytes) -> None:
        nonlocal handled
        await handle(body)
        handled += 1

    for _ in range(20):
        await sender.send(queue.name, str(uuid4()), {"job_id": job_id})
    # A job that does not exist is no problem either.
    await sender.send(queue.name, str(uuid4()), {"job_id": str(uuid4())})
    async with receiving(queue.name, counting), receiving(queue.name, counting):
        await until(lambda: handled == 21)
    assert len(processors.look_ups) == 1
    assert len(processors.calls) == 1
    events = (await client.get(f"/api/v1/payments/{payment_id}/events")).json()
    assert [event["new_state"] for event in events][-2:] == ["RECONCILING", "SUCCEEDED"]


async def test_crashed_worker_gives_the_message_to_another(
    sender: RabbitMQSender, queue: AbstractQueue
) -> None:
    started, finished = [], []

    async def never_ends(body: bytes) -> None:
        started.append(body)
        await asyncio.Event().wait()

    async def works(body: bytes) -> None:
        finished.append(body)

    await sender.send(queue.name, "m-1", {"job_id": "1"})
    async with rabbitmq_relay() as relay:
        crashing = RabbitMQReceiver(relay.url, queue.name, never_ends, at_once=1, timeout_seconds=5)
        task = asyncio.create_task(crashing.run(asyncio.Event(), on_alive=lambda: None))
        await until(lambda: started)
        relay.cut()
        task.cancel()
    async with receiving(queue.name, works):
        await until(lambda: finished)
    assert finished == started


async def test_reconnects(sender: RabbitMQSender, queue: AbstractQueue) -> None:
    received = []

    async def handle(body: bytes) -> None:
        received.append(json.loads(body)["job_id"])

    async with rabbitmq_relay() as relay, receiving(queue.name, handle, url=relay.url):
        await sender.send(queue.name, "m-1", {"job_id": "1"})
        await until(lambda: received == ["1"])
        relay.cut()
        await sender.send(queue.name, "m-2", {"job_id": "2"})
        await until(lambda: "2" in received)


async def test_failed_messages_are_tried_again(
    sender: RabbitMQSender, queue: AbstractQueue
) -> None:
    tries = 0

    async def fails_twice(body: bytes) -> None:
        nonlocal tries
        tries += 1
        if tries < 3:
            raise OSError("Postgres is restarting")

    await sender.send(queue.name, "m-1", {"job_id": "1"})
    async with receiving(queue.name, fails_twice):
        await until(lambda: tries == 3)
    assert await arrived(queue) == []


@pytest.mark.parametrize(
    "body", [{}, {"job_id": "not an ID"}, {"something": "else"}], ids=["empty", "bad ID", "other"]
)
async def test_bad_message_goes_to_the_dead_queue(
    sender: RabbitMQSender,
    channel: AbstractChannel,
    queue: AbstractQueue,
    handle: MessageHandler,
    body: dict[str, str],
) -> None:
    tries = 0

    async def counting(body: bytes) -> None:
        nonlocal tries
        tries += 1
        try:
            await handle(body)
        except BadMessageError:
            raise
        raise AssertionError("it was accepted")

    await sender.send(queue.name, "m-1", body)
    async with receiving(queue.name, counting):
        await until(lambda: tries)
        dead = await channel.get_queue(f"{queue.name}.dead", ensure=False)
        async with asyncio.timeout(5):
            while not (found := await arrived(dead)):  # noqa: ASYNC110
                await asyncio.sleep(0.05)
    assert found == [{"message_id": "m-1", **body}]
    assert tries == 1


async def test_stopping_finishes_what_was_started(
    sender: RabbitMQSender, queue: AbstractQueue
) -> None:
    started, finished = [], []

    async def slow(body: bytes) -> None:
        started.append(body)
        await asyncio.sleep(0.3)
        finished.append(body)

    for number in range(5):
        await sender.send(queue.name, f"m-{number}", {"job_id": str(number)})
    async with receiving(queue.name, slow, at_once=2) as stop:
        await until(lambda: len(started) == 2)
        stop.set()
    # Never more than two at once, and the others are left for someone else.
    assert len(finished) == 2
    assert len(await arrived(queue)) == 3
