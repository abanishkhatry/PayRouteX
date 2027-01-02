"""The one place that changes a payment's status, with its order and its history.

A payment that becomes UNKNOWN also gets a follow-up job here, so none can be forgotten, and the
job is closed here when we know what happened.
"""

from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payment_state import PaymentStatus, ensure_can_transition, is_final
from app.models import (
    JobStatus,
    Order,
    OrderStatus,
    OutboxEvent,
    Payment,
    PaymentAttempt,
    PaymentEvent,
    ReconciliationJob,
)

STATUS_CHANGED = "STATUS_CHANGED"
RECONCILIATION_REQUESTED = "RECONCILIATION_REQUESTED"

_ORDER_STATUS = {
    PaymentStatus.SUCCEEDED: OrderStatus.PAID,
    PaymentStatus.FAILED: OrderStatus.PAYMENT_FAILED,
}


async def change_payment_status(
    session: AsyncSession,
    *,
    payment_id: UUID,
    order_id: UUID,
    version: int,
    current: PaymentStatus,
    new: PaymentStatus,
    details: dict[str, Any],
    attempt: PaymentAttempt | None = None,
    attempt_id: UUID | None = None,
    event_type: str = STATUS_CHANGED,
    **values: Any,
) -> bool:
    """Change a payment's status, with its order and history. Does not commit.

    Returns False, having changed nothing, if the payment is no longer as we last saw it.
    """
    ensure_can_transition(current, new)
    changed = await session.scalar(
        update(Payment)
        .where(Payment.id == payment_id, Payment.status == current, Payment.version == version)
        .values(
            status=new,
            version=version + 1,
            completed_at=func.now() if is_final(new) else None,
            **values,
        )
        .returning(Payment.id)
        .execution_options(synchronize_session=False)
    )
    if changed is None:
        return False
    if new in _ORDER_STATUS:
        await session.execute(
            update(Order).where(Order.id == order_id).values(status=_ORDER_STATUS[new])
        )
    if attempt is not None:
        session.add(attempt)
        await session.flush()
        attempt_id = attempt.id
    session.add(
        PaymentEvent(
            payment_id=payment_id,
            attempt_id=attempt_id,
            event_type=event_type,
            previous_state=current,
            new_state=new,
            details=details,
        )
    )
    # Later, a check without an answer goes from RECONCILING back to UNKNOWN. It has a job already.
    if current is PaymentStatus.PROCESSING and new is PaymentStatus.UNKNOWN:
        if attempt_id is None:
            raise ValueError("An UNKNOWN payment needs the attempt to ask about")
        request_reconciliation(session, payment_id, attempt_id)
    if current is PaymentStatus.RECONCILING and new is not PaymentStatus.UNKNOWN:
        await _finish_reconciliation(session, payment_id)
    await session.flush()
    return True


def request_reconciliation(session: AsyncSession, payment_id: UUID, attempt_id: UUID) -> None:
    """Save a follow-up job and the message about it. Does not commit."""
    job_id = uuid4()
    session.add(ReconciliationJob(id=job_id, payment_id=payment_id, attempt_id=attempt_id))
    tell_workers(session, payment_id, job_id)


def tell_workers(
    session: AsyncSession, payment_id: UUID, job_id: UUID, *, wait_seconds: float = 0
) -> None:
    """Save a message that a job needs a check. Does not commit."""
    session.add(
        OutboxEvent(
            aggregate_id=payment_id,
            event_type=RECONCILIATION_REQUESTED,
            payload={"job_id": str(job_id)},
            send_after=func.now() + timedelta(seconds=wait_seconds),
        )
    )


async def _finish_reconciliation(session: AsyncSession, payment_id: UUID) -> None:
    # Only one can be running: a payment never has two unclear attempts.
    await session.execute(
        update(ReconciliationJob)
        .where(
            ReconciliationJob.payment_id == payment_id,
            ReconciliationJob.status == JobStatus.RUNNING,
        )
        .values(status=JobStatus.RESOLVED, lease_owner=None, lease_expires_at=None)
        .execution_options(synchronize_session=False)
    )
