"""Finds work that was forgotten, and gets it moving again.

Normally a request or a message takes care of everything. This is for when a program crashed or a
message was lost. All of it can be read from Postgres, so nothing else has to survive.

Searching again, or in two programs at once, does no harm: everything here looks at the current
state again after locking it. app/workers/sweeper.py runs this every few seconds.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from sqlalchemy import String, and_, cast, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.domain.attempt_state import AttemptStatus
from app.domain.payment_state import PaymentStatus
from app.models import JobStatus, OutboxEvent, Payment, PaymentAttempt, ReconciliationJob
from app.services.execution import PaymentTools, execute_payment
from app.services.leases import mark_expired_attempts_unknown
from app.services.payment_status import (
    change_payment_status,
    request_reconciliation,
    tell_workers,
)

logger = logging.getLogger(__name__)

NEVER_STARTED = "NEVER_STARTED"

# Starting a payment means calling a processor, so these are done a few at a time.
PAYMENTS_AT_ONCE = 10


@dataclass(frozen=True)
class RecoveryRules:
    # How long something may lie still before we call it forgotten. Much longer than it takes a
    # request to go on, or a message to arrive.
    grace_seconds: float = 30
    # We may charge only this long after the customer clicked "Pay".
    late_charge_limit_seconds: float = 600


async def sweep(
    sessions: async_sessionmaker[AsyncSession],
    tools: PaymentTools,
    rules: RecoveryRules,
    *,
    limit: int = 100,
) -> bool:
    """One search for everything. Returns whether there is probably more to find."""

    async def in_session(search: Callable[[AsyncSession], Awaitable[int]]) -> int:
        async with sessions() as session:
            return await search(session)

    async def expired_attempts(session: AsyncSession) -> int:
        return len(await mark_expired_attempts_unknown(session, limit))

    searches: dict[str, tuple[Awaitable[int], int]] = {
        "attempts whose backend crashed": (in_session(expired_attempts), limit),
        "unclear payments without a job": (
            in_session(lambda session: create_missing_jobs(session, limit)),
            limit,
        ),
        "jobs without a message": (
            in_session(lambda session: send_missing_messages(session, rules, limit)),
            limit,
        ),
        "payments that never started": (
            finish_stuck_payments(sessions, tools, rules),
            PAYMENTS_AT_ONCE,
        ),
    }
    more = False
    for what, (search, most) in searches.items():
        try:
            found = await search
        except Exception as error:
            # A problem with one kind of work must not stop the others.
            logger.error(
                "Could not search for %s", what, extra={"error_type": type(error).__name__}
            )
            continue
        if found:
            logger.warning("Recovered %s %s", found, what)
        more = more or found >= most
    return more


async def create_missing_jobs(session: AsyncSession, limit: int = 100) -> int:
    """For payments that became UNKNOWN before jobs existed."""
    has_job = exists().where(ReconciliationJob.attempt_id == PaymentAttempt.id)
    missing = (
        select(PaymentAttempt.id, PaymentAttempt.payment_id)
        .join(Payment, Payment.id == PaymentAttempt.payment_id)
        .where(
            Payment.status == PaymentStatus.UNKNOWN,
            PaymentAttempt.status == AttemptStatus.UNKNOWN,
            ~has_job,
        )
    )
    found = (await session.execute(missing.order_by(Payment.created_at).limit(limit))).all()
    await session.commit()
    created = 0
    for attempt_id, payment_id in found:
        # Only one program can hold the payment. The next one then sees the job.
        await session.execute(select(Payment.id).where(Payment.id == payment_id).with_for_update())
        if (await session.execute(missing.where(PaymentAttempt.id == attempt_id))).first():
            request_reconciliation(session, payment_id, attempt_id)
            created += 1
        await session.commit()
    return created


async def send_missing_messages(
    session: AsyncSession, rules: RecoveryRules, limit: int = 100
) -> int:
    """For jobs whose worker crashed, or whose message was lost."""
    long_ago = func.now() - timedelta(seconds=rules.grace_seconds)
    still_waiting = exists().where(
        OutboxEvent.published_at.is_(None),
        OutboxEvent.aggregate_id == ReconciliationJob.payment_id,
        OutboxEvent.payload["job_id"].astext == cast(ReconciliationJob.id, String),
    )
    jobs = (
        await session.scalars(
            select(ReconciliationJob)
            .where(
                or_(
                    and_(
                        ReconciliationJob.status == JobStatus.PENDING,
                        ReconciliationJob.next_attempt_at <= long_ago,
                    ),
                    and_(
                        ReconciliationJob.status == JobStatus.RUNNING,
                        ReconciliationJob.lease_expires_at <= func.now(),
                    ),
                ),
                # Sending a message changes this too, so each job gets one only now and then.
                ReconciliationJob.updated_at <= long_ago,
                # For example, RabbitMQ is down. The message will go out when it is back.
                ~still_waiting,
            )
            .order_by(ReconciliationJob.updated_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
    ).all()
    for job in jobs:
        job.updated_at = func.now()
        tell_workers(session, job.payment_id, job.id)
    await session.commit()
    return len(jobs)


async def finish_stuck_payments(
    sessions: async_sessionmaker[AsyncSession], tools: PaymentTools, rules: RecoveryRules
) -> int:
    """For payments that are still PENDING because their backend crashed before calling anyone.
    So we know that nobody was charged."""
    async with sessions() as session:
        found = (
            await session.execute(
                select(
                    Payment.id,
                    Payment.created_at
                    >= func.now() - timedelta(seconds=rules.late_charge_limit_seconds),
                )
                .where(
                    Payment.status == PaymentStatus.PENDING,
                    Payment.created_at <= func.now() - timedelta(seconds=rules.grace_seconds),
                )
                .order_by(Payment.created_at)
                .limit(PAYMENTS_AT_ONCE)
            )
        ).all()

    async def finish(payment_id: UUID, may_charge: bool) -> bool:
        try:
            async with sessions() as session:
                if may_charge:
                    await execute_payment(session, tools, payment_id)
                else:
                    await _give_up(session, payment_id)
        except Exception as error:
            # The others must still be finished. The next search finds this one again.
            logger.error(
                "Could not finish payment %s",
                payment_id,
                extra={"error_type": type(error).__name__},
            )
            return False
        return True

    finished = await asyncio.gather(
        *(finish(payment_id, may_charge) for payment_id, may_charge in found)
    )
    # Without the failed ones, so that they cannot make us search again without a pause.
    return sum(finished)


async def _give_up(session: AsyncSession, payment_id: UUID) -> None:
    payment = await session.get_one(Payment, payment_id)
    changed = payment.status == PaymentStatus.PENDING and await change_payment_status(
        session,
        payment_id=payment.id,
        order_id=payment.order_id,
        version=payment.version,
        current=PaymentStatus.PENDING,
        new=PaymentStatus.FAILED,
        details={"reason": NEVER_STARTED},
        failure_code=NEVER_STARTED,
    )
    # If not changed, someone else has just started it.
    await (session.commit() if changed else session.rollback())
