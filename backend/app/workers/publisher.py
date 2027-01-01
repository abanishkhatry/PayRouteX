"""The program that sends saved messages to RabbitMQ: python -m app.workers.publisher"""

import asyncio
import logging

from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.config import get_settings
from app.core.database import create_engine
from app.core.logging import configure_logging
from app.messaging.rabbitmq import RabbitMQSender
from app.services.outbox import send_waiting_messages
from app.workers.loop import repeat, stop_on_signal

logger = logging.getLogger(__name__)

BATCH = 100


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    sender = RabbitMQSender(
        str(settings.rabbitmq_url), timeout_seconds=settings.broker_timeout_seconds
    )

    async def send() -> bool:
        async with sessions() as session:
            sent = await send_waiting_messages(session, sender, BATCH)
        if sent:
            logger.info("Sent %s messages", sent)
        return sent == BATCH

    try:
        await repeat(send, pause_seconds=settings.outbox_poll_seconds, stop=stop_on_signal())
    finally:
        await sender.aclose()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
