"""Finds attempts whose backend never came back with a result.

Every attempt has a lease while a processor is being called: who is calling, and until when. If
the time runs out and there is still no result, the backend probably crashed.

That does NOT mean the customer was not charged. The processor may have taken the money just
before the crash. So the attempt and its payment become UNKNOWN, and nobody else is asked.

Nothing runs this yet. Milestone 6 adds the worker that does, and that then asks the processor
what really happened.
"""

import logging
from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.attempt_state import AttemptStatus, ensure_attempt_can_transition
from app.domain.failures import FailureCategory
from app.domain.payment_state import PaymentStatus
from app.models import Payment, PaymentAttempt
from app.services.payment_status import change_payment_status

logger = logging.getLogger(__name__)

LEASE_EXPIRED = "LEASE_EXPIRED"

# Postgres's clock, because different computers' clocks can disagree.
_HAS_EXPIRED = (
    PaymentAttempt.status == AttemptStatus.DISPATCHING,
    PaymentAttempt.lease_expires_at <= func.now(),
)


@dataclass(frozen=True)
class LeaseTerms:
    """Saved with every attempt this backend starts."""

    owner: str
    seconds: float


async def mark_expired_attempts_unknown(session: AsyncSession, limit: int = 100) -> list[UUID]:
    """Returns the payments that became UNKNOWN, longest expired first."""
    attempt_ids = (
        await session.scalars(
            select(PaymentAttempt.id)
            .where(*_HAS_EXPIRED)
            .order_by(PaymentAttempt.lease_expires_at)
            .limit(limit)
        )
    ).all()
    await session.commit()
    # A transaction each, so a problem with one does not undo the others.
    marked = [await _mark_unknown(session, attempt_id) for attempt_id in attempt_ids]
    return [payment_id for payment_id in marked if payment_id is not None]


async def _mark_unknown(session: AsyncSession, attempt_id: UUID) -> UUID | None:
    """None if someone else dealt with it first."""
    # Looks again, now holding the row, because much can change after the search. If someone
    # else holds it, such as the slow backend saving its result, we leave it to them.
    attempt = await session.scalar(
        select(PaymentAttempt)
        .where(PaymentAttempt.id == attempt_id, *_HAS_EXPIRED)
        .with_for_update(skip_locked=True)
    )
    if attempt is None:
        await session.rollback()
        return None
    payment = await session.get_one(Payment, attempt.payment_id, populate_existing=True)
    payment_id, owner = payment.id, attempt.lease_owner

    ensure_attempt_can_transition(AttemptStatus.DISPATCHING, AttemptStatus.UNKNOWN)
    attempt.status = AttemptStatus.UNKNOWN
    attempt.failure_code = LEASE_EXPIRED
    attempt.failure_category = FailureCategory.AMBIGUOUS
    attempt.lease_owner = attempt.lease_expires_at = None
    changed = await change_payment_status(
        session,
        payment_id=payment_id,
        order_id=payment.order_id,
        version=payment.version,
        current=PaymentStatus.PROCESSING,
        new=PaymentStatus.UNKNOWN,
        attempt_id=attempt_id,
        details={
            "processor_id": attempt.processor_id,
            "reason": LEASE_EXPIRED,
            "lease_owner": owner,
        },
    )
    if not changed:
        await session.rollback()
        logger.error("Expired attempt %s does not match its payment %s", attempt_id, payment_id)
        return None
    await session.commit()
    logger.warning("Lease of %s expired, so payment %s is UNKNOWN", owner, payment_id)
    return payment_id
