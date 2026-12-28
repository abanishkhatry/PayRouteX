"""Turns web requests into calls to services/payments.py, and its results into web answers."""

from collections.abc import Sequence
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Response, status
from sqlalchemy import select

from app.core.database import SessionDep
from app.models import Payment, PaymentEvent
from app.schemas.payment import PaymentCreate, PaymentEventOut, PaymentOut
from app.services import payments

router = APIRouter(prefix="/api/v1/payments", tags=["payments"])

# FastAPI reads this from the "Idempotency-Key" header.
IdempotencyKey = Annotated[
    str,
    Header(
        min_length=1,
        max_length=255,
        pattern=r"^[!-~]+$",
        description="Choose one per payment, and send the same one when retrying.",
    ),
]


@router.post(
    "",
    response_model=PaymentOut,
    status_code=status.HTTP_201_CREATED,
    responses={
        200: {"model": PaymentOut, "description": "Repeated request: the existing payment"},
        404: {"description": "Unknown order or card profile"},
        409: {"description": "Key reused with other details, or the order already has a payment"},
    },
)
async def create_payment(
    body: PaymentCreate, idempotency_key: IdempotencyKey, session: SessionDep, response: Response
) -> Payment:
    """Create a payment for an order. Repeating a request returns the same payment."""
    try:
        payment, created = await payments.create_payment(
            session,
            idempotency_key=idempotency_key,
            order_id=body.order_id,
            card_profile_id=body.card_profile_id,
        )
    except payments.OrderNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Order not found") from None
    except payments.CardProfileNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Card profile not found") from None
    except payments.KeyReusedError:
        raise HTTPException(
            status.HTTP_409_CONFLICT, "This Idempotency-Key was used with different details"
        ) from None
    except payments.OrderAlreadyHasPaymentError as error:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            {
                "message": "This order already has a payment",
                "payment_id": str(error.payment_id),
            },
        ) from None

    if not created:
        response.status_code = status.HTTP_200_OK
    # Where to check this payment's status later.
    response.headers["Location"] = f"/api/v1/payments/{payment.id}"
    return payment


@router.get(
    "/{payment_id}",
    response_model=PaymentOut,
    responses={404: {"description": "Unknown payment"}},
)
async def get_payment(payment_id: UUID, session: SessionDep) -> Payment:
    payment = await session.get(Payment, payment_id)
    if payment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")
    return payment


@router.get(
    "/{payment_id}/events",
    response_model=list[PaymentEventOut],
    responses={404: {"description": "Unknown payment"}},
)
async def list_payment_events(payment_id: UUID, session: SessionDep) -> Sequence[PaymentEvent]:
    """The payment's history, oldest first."""
    await get_payment(payment_id, session)
    return (
        await session.scalars(
            select(PaymentEvent)
            .where(PaymentEvent.payment_id == payment_id)
            .order_by(PaymentEvent.id)
        )
    ).all()
