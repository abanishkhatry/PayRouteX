import hashlib
import json
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payment_state import PaymentStatus
from app.models import CardProfile, IdempotencyRecord, Order, Payment, PaymentEvent

# There is only one shop. The customer never chooses this value.
MERCHANT_ID = "global-coffee"
PAYMENT_CREATED = "PAYMENT_CREATED"


class OrderNotFoundError(Exception):
    pass


class CardProfileNotFoundError(Exception):
    pass


class KeyReusedError(Exception):
    """The key was already used for a request with different details."""


class OrderAlreadyHasPaymentError(Exception):
    """A different key was used for an order that already has a payment."""

    def __init__(self, payment_id: UUID) -> None:
        super().__init__(f"Payment {payment_id} already exists for this order")
        self.payment_id = payment_id


def fingerprint(order_id: UUID, card_profile_id: str) -> str:
    """The same details always give the same code, and different details a different one."""
    details = json.dumps([str(order_id), card_profile_id])
    return hashlib.sha256(details.encode()).hexdigest()


async def create_payment(
    session: AsyncSession, *, idempotency_key: str, order_id: UUID, card_profile_id: str
) -> tuple[Payment, bool]:
    """Return the payment, and whether this call created it. Repeating a call is safe."""
    request_fingerprint = fingerprint(order_id, card_profile_id)

    existing = await _find_by_key(session, idempotency_key, request_fingerprint)
    if existing is not None:
        return existing, False

    order = await session.get(Order, order_id)
    if order is None:
        raise OrderNotFoundError
    if await session.get(CardProfile, card_profile_id) is None:
        raise CardProfileNotFoundError

    payment = Payment(
        order_id=order.id,
        card_profile_id=card_profile_id,
        amount_minor=order.amount_minor,
        currency=order.currency,
        status=PaymentStatus.PENDING,
    )
    try:
        # Sent first, so an identical request arriving now waits here until we commit.
        session.add(payment)
        await session.flush()
        session.add_all(
            [
                IdempotencyRecord(
                    merchant_id=MERCHANT_ID,
                    idempotency_key=idempotency_key,
                    request_fingerprint=request_fingerprint,
                    payment_id=payment.id,
                ),
                PaymentEvent(
                    payment_id=payment.id,
                    event_type=PAYMENT_CREATED,
                    new_state=PaymentStatus.PENDING,
                ),
            ]
        )
        # All three rows are saved here, or none of them.
        await session.commit()
    except IntegrityError:
        # Postgres refused a duplicate: another request got there first. Undo ours and use theirs.
        await session.rollback()
        existing = await _find_by_key(session, idempotency_key, request_fingerprint)
        if existing is not None:
            return existing, False
        payment_id = await session.scalar(select(Payment.id).where(Payment.order_id == order_id))
        if payment_id is not None:
            raise OrderAlreadyHasPaymentError(payment_id) from None
        raise
    return payment, True


async def _find_by_key(
    session: AsyncSession, idempotency_key: str, request_fingerprint: str
) -> Payment | None:
    row = (
        await session.execute(
            select(Payment, IdempotencyRecord.request_fingerprint)
            .join(IdempotencyRecord, IdempotencyRecord.payment_id == Payment.id)
            .where(
                IdempotencyRecord.merchant_id == MERCHANT_ID,
                IdempotencyRecord.idempotency_key == idempotency_key,
            )
        )
    ).one_or_none()
    if row is None:
        return None
    payment, saved_fingerprint = row
    if saved_fingerprint != request_fingerprint:
        raise KeyReusedError
    return payment
