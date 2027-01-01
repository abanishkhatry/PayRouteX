"""The program that settles UNKNOWN payments: python -m app.workers.reconciler

It receives the IDs of reconciliation jobs. Everything else it reads from Postgres, so a message
that is old or arrives twice does no harm.
"""

import asyncio
import logging
from uuid import UUID

from pydantic import BaseModel, ValidationError

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.messaging.broker import RECONCILIATION_QUEUE, BadMessageError, MessageHandler
from app.messaging.rabbitmq import RabbitMQReceiver
from app.services.reconciliation import ReconciliationRules, reconcile
from app.startup import Resources, open_resources
from app.workers.loop import beat, stop_on_signal

logger = logging.getLogger(__name__)


class _JobMessage(BaseModel):
    job_id: UUID


def job_handler(resources: Resources, rules: ReconciliationRules) -> MessageHandler:
    async def handle(body: bytes) -> None:
        try:
            job_id = _JobMessage.model_validate_json(body).job_id
        except ValidationError:
            raise BadMessageError from None
        async with resources.sessions() as session:
            handled = await reconcile(session, resources.tools, job_id, rules)
        # Not handled means that it is settled already, not due yet, or another worker has it.
        logger.info("Checked job %s" if handled else "Nothing to do for job %s", job_id)

    return handle


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    rules = ReconciliationRules(
        late_charge_limit_seconds=settings.late_charge_limit_seconds,
        first_wait_seconds=settings.reconciliation_first_wait_seconds,
        longest_wait_seconds=settings.reconciliation_longest_wait_seconds,
        max_checks=settings.reconciliation_max_checks,
    )
    async with open_resources(settings, "reconciler") as resources:
        receiver = RabbitMQReceiver(
            str(settings.rabbitmq_url),
            RECONCILIATION_QUEUE,
            job_handler(resources, rules),
            at_once=settings.worker_messages_at_once,
            timeout_seconds=settings.broker_timeout_seconds,
        )
        await receiver.run(stop_on_signal(), on_alive=beat)


if __name__ == "__main__":
    asyncio.run(main())
