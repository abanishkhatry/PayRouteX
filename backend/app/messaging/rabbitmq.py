"""The only file that knows we use RabbitMQ."""

import asyncio
import contextlib
import json
import logging
from collections.abc import Callable, Mapping

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractIncomingMessage
from aio_pika.exceptions import AMQPError

from app.core.logging import correlation_id
from app.messaging.broker import BadMessageError, MessageHandler, SendError

logger = logging.getLogger(__name__)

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


class RabbitMQReceiver:
    """Hands messages to "handle", and tells RabbitMQ "done" only after it has finished.

    If this program crashes before that, RabbitMQ gives the message to another one. So the same
    message may be handled twice.
    """

    def __init__(
        self,
        url: str,
        queue: str,
        handle: MessageHandler,
        *,
        at_once: int,
        timeout_seconds: float,
        retry_seconds: float = 1,
    ) -> None:
        self._url = url
        self._queue = queue
        self._handle = handle
        self._at_once = at_once
        self._timeout_seconds = timeout_seconds
        self._retry_seconds = retry_seconds
        self._in_progress: set[asyncio.Task[None]] = set()

    async def run(self, stop: asyncio.Event, *, on_alive: Callable[[], None]) -> None:
        """Receive until stopped. Reconnects after any problem. Calls on_alive about once a second,
        to show that this program is not stuck."""
        while not stop.is_set():
            try:
                await self._receive(stop, on_alive)
            except _BROKER_ERRORS as error:
                logger.warning(
                    "Cannot receive messages", extra={"error_type": type(error).__name__}
                )
            on_alive()
            await _wait(stop, 1)

    async def _receive(self, stop: asyncio.Event, on_alive: Callable[[], None]) -> None:
        async with asyncio.timeout(self._timeout_seconds):
            connection = await aio_pika.connect(self._url)
        try:
            async with asyncio.timeout(self._timeout_seconds):
                channel = await connection.channel()
                # RabbitMQ never gives us more unfinished messages than this.
                await channel.set_qos(prefetch_count=self._at_once)
                await declare_queue(channel, self._queue)
                queue = await channel.get_queue(self._queue)

                async def start(message: AbstractIncomingMessage) -> None:
                    task = asyncio.create_task(self._handle_one(message, stop))
                    self._in_progress.add(task)
                    task.add_done_callback(self._in_progress.discard)

                tag = await queue.consume(start)
            while not (stop.is_set() or connection.is_closed or channel.is_closed):
                on_alive()
                await _wait(stop, 1)
            if stop.is_set() and not channel.is_closed:
                async with asyncio.timeout(self._timeout_seconds):
                    await queue.cancel(tag)
            # Finish what was started, so that nobody has to do it again.
            if self._in_progress:
                await asyncio.gather(*self._in_progress)
        finally:
            with contextlib.suppress(*_BROKER_ERRORS):
                await connection.close()

    async def _handle_one(self, message: AbstractIncomingMessage, stop: asyncio.Event) -> None:
        # Lets us find everything that one message caused in the logs.
        correlation_id.set(message.message_id)
        try:
            try:
                await self._handle(message.body)
            except BadMessageError:
                logger.error("A message makes no sense, so it goes to the dead queue")
                await message.reject(requeue=False)
            except Exception as error:
                # For example, Postgres is restarting. Each time, we wait twice as long.
                logger.warning(
                    "A message will be tried again", extra={"error_type": type(error).__name__}
                )
                times = message.headers.get("x-delivery-count", 0)
                await _wait(
                    stop, self._retry_seconds * 2 ** (times if isinstance(times, int) else 0)
                )
                await message.reject(requeue=True)
            else:
                await message.ack()
        except _BROKER_ERRORS as error:
            # The connection broke, so RabbitMQ will hand the message out again.
            logger.warning("Could not finish a message", extra={"error_type": type(error).__name__})


async def _wait(stop: asyncio.Event, seconds: float) -> None:
    """Less than "seconds" if we are asked to stop."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), seconds)
