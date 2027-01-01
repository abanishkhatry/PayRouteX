"""Sending saved messages, with a real RabbitMQ."""

import asyncio
from collections import Counter
from collections.abc import Mapping
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from aio_pika.abc import AbstractChannel, AbstractQueue
from sqlalchemy import Engine, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.messaging.broker import SendError
from app.messaging.rabbitmq import RabbitMQSender
from app.models import OutboxEvent
from app.services import outbox
from tests.integration.rabbitmq import arrived, rabbitmq_relay
from tests.integration.real_processor import free_port

pytestmark = pytest.mark.integration


async def send(engine: AsyncEngine, sender: Any, limit: int = 100) -> int:
    async with async_sessionmaker(engine)() as session:
        return await outbox.send_waiting_messages(session, sender, limit)


def save_messages(engine: Engine, count: int) -> list[UUID]:
    ids = [uuid4() for _ in range(count)]
    with Session(engine) as session:
        for id in ids:
            session.add(
                OutboxEvent(
                    id=id,
                    aggregate_id=uuid4(),
                    event_type="RECONCILIATION_REQUESTED",
                    payload={"job_id": f"job of {id}"},
                )
            )
            # Separate transactions, so that each has its own time.
            session.commit()
    return ids


def state(engine: Engine, ids: list[UUID]) -> list[tuple[bool, int]]:
    """For each message: whether it was sent, and how many times we tried."""
    with Session(engine) as session:
        rows = session.execute(
            select(OutboxEvent.id, OutboxEvent.published_at, OutboxEvent.publish_attempts).where(
                OutboxEvent.id.in_(ids)
            )
        ).all()
    found = {id: (sent_at is not None, attempts) for id, sent_at, attempts in rows}
    return [found[id] for id in ids]


async def test_messages_arrive_once_and_in_order(
    database_engine: Engine, async_engine: AsyncEngine, sender: RabbitMQSender, queue: AbstractQueue
) -> None:
    ids = save_messages(database_engine, 5)
    assert await send(async_engine, sender, limit=3) == 3
    assert await send(async_engine, sender, limit=3) == 2
    assert await send(async_engine, sender, limit=3) == 0
    assert await arrived(queue) == [{"message_id": str(id), "job_id": f"job of {id}"} for id in ids]
    assert state(database_engine, ids) == [(True, 1)] * 5


async def test_several_publishers_share_the_work(
    database_engine: Engine, async_engine: AsyncEngine, sender: RabbitMQSender, queue: AbstractQueue
) -> None:
    ids = save_messages(database_engine, 60)

    async def publisher() -> int:
        own = RabbitMQSender(str(get_settings().rabbitmq_url), timeout_seconds=5)
        total = 0
        try:
            for _ in range(10):
                total += await send(async_engine, own, limit=10)
        finally:
            await own.aclose()
        return total

    counts = await asyncio.gather(*(publisher() for _ in range(4)))
    assert sum(counts) == 60
    assert Counter(message["message_id"] for message in await arrived(queue)) == {
        str(id): 1 for id in ids
    }


async def test_rabbitmq_is_down_and_comes_back(
    database_engine: Engine, async_engine: AsyncEngine, sender: RabbitMQSender, queue: AbstractQueue
) -> None:
    ids = save_messages(database_engine, 3)
    nobody = RabbitMQSender(f"amqp://guest:guest@127.0.0.1:{free_port()}/", timeout_seconds=1)
    for _ in range(2):
        assert await send(async_engine, nobody) == 0
    # It stops at the first problem instead of trying them all.
    assert sorted(state(database_engine, ids)) == [(False, 0), (False, 1), (False, 1)]
    assert await send(async_engine, sender) == 3
    assert len(await arrived(queue)) == 3


async def test_connection_breaks_and_the_same_sender_recovers(
    database_engine: Engine, async_engine: AsyncEngine, queue: AbstractQueue
) -> None:
    async with rabbitmq_relay() as relay:
        sender = RabbitMQSender(relay.url, timeout_seconds=2)
        [first] = save_messages(database_engine, 1)
        assert await send(async_engine, sender) == 1
        relay.cut()
        [second] = save_messages(database_engine, 1)
        # Noticing may take one failed try.
        sent = [await send(async_engine, sender) for _ in range(2)]
        assert sum(sent) == 1
        await sender.aclose()
    assert {message["message_id"] for message in await arrived(queue)} == {str(first), str(second)}


class Scripted:
    """A pretend broker that does what the test says."""

    def __init__(self, failing: set[UUID] | None = None, crash: bool = False) -> None:
        self.failing, self.crash = failing or set(), crash
        self.received: list[str] = []

    async def send(self, queue: str, message_id: str, body: Mapping[str, object]) -> None:
        if UUID(message_id) in self.failing:
            raise SendError("Refused")
        self.received.append(message_id)
        if self.crash:
            raise SystemError("power cut")


async def test_crash_after_sending_sends_it_again(
    database_engine: Engine, async_engine: AsyncEngine, queue_name: str
) -> None:
    """Twice is fine. Never would not be."""
    ids = save_messages(database_engine, 1)
    broker = Scripted(crash=True)
    with pytest.raises(SystemError):
        await send(async_engine, broker)
    assert state(database_engine, ids) == [(False, 0)]
    broker.crash = False
    assert await send(async_engine, broker) == 1
    assert broker.received == [str(ids[0])] * 2


async def test_bad_message_does_not_block_the_others(
    database_engine: Engine, async_engine: AsyncEngine, queue_name: str
) -> None:
    bad, *good = save_messages(database_engine, 3)
    broker = Scripted(failing={bad})
    assert [await send(async_engine, broker) for _ in range(2)] == [0, 2]
    assert broker.received == [str(id) for id in good]
    assert state(database_engine, [bad])[0] == (False, 2)


async def test_message_handed_out_too_often_goes_to_the_dead_queue(
    database_engine: Engine,
    async_engine: AsyncEngine,
    sender: RabbitMQSender,
    channel: AbstractChannel,
    queue: AbstractQueue,
) -> None:
    [id] = save_messages(database_engine, 1)
    await send(async_engine, sender)
    times = 0
    while (message := await queue.get(fail=False)) is not None:
        times += 1
        assert times < 20, "it would go round forever"
        # What happens to a message when its worker crashes.
        await message.reject(requeue=True)
    assert times == 6
    dead = await channel.get_queue(f"{queue.name}.dead", ensure=False)
    async with asyncio.timeout(5):
        while not (found := await arrived(dead)):  # noqa: ASYNC110
            await asyncio.sleep(0.05)
    assert [message["message_id"] for message in found] == [str(id)]


async def test_message_waits_until_its_time(
    database_engine: Engine, async_engine: AsyncEngine, queue_name: str
) -> None:
    later, now = save_messages(database_engine, 2)

    def change(seconds: float) -> None:
        with Session(database_engine) as session:
            session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id == later)
                .values(send_after=func.now() + timedelta(seconds=seconds))
            )
            session.commit()

    change(60)
    broker = Scripted()
    assert await send(async_engine, broker) == 1
    assert broker.received == [str(now)]
    assert state(database_engine, [later]) == [(False, 0)]
    change(0)
    assert await send(async_engine, broker) == 1
    assert broker.received == [str(now), str(later)]
