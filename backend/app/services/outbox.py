"""Sends the messages that were saved in outbox_events.

A message is marked as sent only after the broker has confirmed it. If we crash in between, it is
sent twice. That is fine, because the workers ignore a job that is already being handled. The
other order could lose it, and then nobody would ever look into the payment.
"""

import logging

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.messaging.broker import RECONCILIATION_QUEUE, MessageSender, SendError
from app.models import OutboxEvent
from app.services.payment_status import RECONCILIATION_REQUESTED

logger = logging.getLogger(__name__)

_QUEUES = {RECONCILIATION_REQUESTED: RECONCILIATION_QUEUE}


async def send_waiting_messages(
    session: AsyncSession, sender: MessageSender, limit: int = 100
) -> int:
    """Returns how many were sent. Stops at the first problem and leaves the rest for later."""
    # The rows stay locked while we send, so another publisher skips them. That holds a
    # transaction open, but only on rows that nobody else waits for, and sending has a time limit.
    # Messages that failed before go last, so one bad message cannot block the others.
    events = (
        await session.scalars(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None), OutboxEvent.send_after <= func.now())
            .order_by(OutboxEvent.publish_attempts, OutboxEvent.send_after)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
    ).all()
    sent = 0
    for event in events:
        event.publish_attempts += 1
        try:
            await sender.send(_QUEUES[event.event_type], str(event.id), event.payload)
        except SendError as error:
            logger.warning("Could not send message %s", event.id, extra={"error_type": str(error)})
            break
        event.published_at = func.now()
        sent += 1
    await session.commit()
    return sent
