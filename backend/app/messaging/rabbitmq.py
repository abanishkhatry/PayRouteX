"""The only file that knows we use RabbitMQ."""

import asyncio
import json
from collections.abc import Mapping

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractConnection
from aio_pika.exceptions import AMQPError

from app.messaging.broker import SendError

# RuntimeError is what the library raises when its channel has closed.
_BROKER_ERRORS = (AMQPError, OSError, TimeoutError, RuntimeError)


async def declare_queue(channel: AbstractChannel, name: str) -> None:
    """Creates the queue if it is missing. The same settings must be used everywhere."""
    dead = f"{name}.dead"
    await channel.declare_queue(dead, durable=True, arguments={"x-queue-type": "quorum"})
    await channel.declare_queue(
        name,
        # Kept on disk, so a restart of RabbitMQ loses nothing.
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            # A message that was handed out this many times without being finished is moved to the
            # dead queue, so it cannot keep the workers busy forever.
            "x-delivery-limit": 5,
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": dead,
        },
    )


class RabbitMQSender:
    """Connects when first needed, and again after any problem."""

    def __init__(self, url: str, *, timeout_seconds: float) -> None:
        self._url = url
        self._timeout_seconds = timeout_seconds
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._declared: set[str] = set()

    async def send(self, queue: str, message_id: str, body: Mapping[str, object]) -> None:
        message = aio_pika.Message(
            json.dumps(body).encode(),
            content_type="application/json",
            message_id=message_id,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        try:
            async with asyncio.timeout(self._timeout_seconds):
                channel = await self._open_channel()
                if queue not in self._declared:
                    await declare_queue(channel, queue)
                    self._declared.add(queue)
                # "mandatory" makes it an error if there is no such queue. Returns when RabbitMQ
                # has confirmed that the message is stored.
                await channel.default_exchange.publish(message, routing_key=queue, mandatory=True)
        except _BROKER_ERRORS as error:
            await self.aclose()
            # Only the type: the message can contain the address and password.
            raise SendError(type(error).__name__) from None

    async def _open_channel(self) -> AbstractChannel:
        if self._channel is None or self._channel.is_closed:
            await self.aclose()
            self._connection = await aio_pika.connect(self._url)
            self._channel = await self._connection.channel(
                publisher_confirms=True, on_return_raises=True
            )
        return self._channel

    async def aclose(self) -> None:
        connection, self._connection, self._channel = self._connection, None, None
        self._declared.clear()
        if connection is not None:
            try:
                async with asyncio.timeout(self._timeout_seconds):
                    await connection.close()
            except _BROKER_ERRORS:
                pass  # It was broken already.
