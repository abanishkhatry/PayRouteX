"""What the rest of the app knows about the message broker.

Only rabbitmq.py knows that it is RabbitMQ, so another one could replace it later.
"""

from collections.abc import Awaitable, Callable, Mapping
from typing import Protocol

RECONCILIATION_QUEUE = "payment.reconciliation"


class SendError(Exception):
    """The broker did not confirm the message. It may still have arrived."""


class BadMessageError(Exception):
    """The message can never be understood, so trying again would not help."""


# Gets the contents of one message. Returning means "done", so everything must be saved by then.
# Any error other than BadMessageError means "try again later".
MessageHandler = Callable[[bytes], Awaitable[None]]


class MessageSender(Protocol):
    async def send(self, queue: str, message_id: str, body: Mapping[str, object]) -> None:
        """Returns only once the broker has stored the message. Otherwise raises SendError."""
        ...
