"""Helpers for tests that use a real RabbitMQ."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import aio_pika
from aio_pika.abc import AbstractQueue

from app.core.config import get_settings


async def arrived(queue: AbstractQueue) -> list[dict[str, Any]]:
    bodies = []
    while (message := await queue.get(fail=False)) is not None:
        assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        bodies.append({"message_id": message.message_id, **json.loads(message.body)})
        await message.ack()
    return bodies


class Relay:
    """Stands between us and RabbitMQ, so that a test can cut the connection."""

    def __init__(self) -> None:
        self.url = ""
        self._writers: list[asyncio.StreamWriter] = []

    def cut(self) -> None:
        for writer in self._writers:
            writer.transport.abort()
        self._writers.clear()

    async def connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        target = get_settings().rabbitmq_url
        up_reader, up_writer = await asyncio.open_connection(target.host, target.port)
        self._writers.extend([writer, up_writer])

        async def copy(source: asyncio.StreamReader, to: asyncio.StreamWriter) -> None:
            try:
                while data := await source.read(4096):
                    to.write(data)
                    await to.drain()
            except OSError:
                pass
            finally:
                to.close()

        await asyncio.gather(copy(reader, up_writer), copy(up_reader, writer))


@asynccontextmanager
async def rabbitmq_relay() -> AsyncIterator[Relay]:
    relay = Relay()
    async with await asyncio.start_server(relay.connect, "127.0.0.1", 0) as server:
        target = get_settings().rabbitmq_url
        port = server.sockets[0].getsockname()[1]
        relay.url = f"amqp://{target.username}:{target.password}@127.0.0.1:{port}/"
        yield relay
        relay.cut()
