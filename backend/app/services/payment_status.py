"""The one place that changes a payment's status, with its order and its history."""

from typing import Any
from uuid import UUID

from sqlalchemy import func, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payment_state import PaymentStatus, ensure_can_transition, is_final
from app.models import Order, OrderStatus, Payment, PaymentAttempt, PaymentEvent

STATUS_CHANGED = "STATUS_CHANGED"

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
    await session.flush()
    return True
