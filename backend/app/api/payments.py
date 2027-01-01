"""Turns web requests into calls to the payment services, and their results into web answers."""

from collections.abc import Sequence
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import SessionDep
from app.domain.payment_state import PaymentStatus
from app.domain.routing import PaymentRouter
from app.models import Payment, PaymentAttempt, PaymentEvent, Processor, RoutingDecision
from app.processors.adapter import ProcessorAdapter
from app.schemas.payment import (
    PaymentAttemptOut,
    PaymentCreate,
    PaymentEventOut,
    PaymentOut,
    RoutingDecisionOut,
)
from app.services import execution, payments
from app.services.processor_metrics import ProcessorMetrics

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


def get_processors(request: Request) -> ProcessorAdapter:
    adapter: ProcessorAdapter = request.app.state.processors
    return adapter


def get_payment_router(request: Request) -> PaymentRouter:
    payment_router: PaymentRouter = request.app.state.payment_router
    return payment_router


def get_processor_metrics(request: Request) -> ProcessorMetrics:
    metrics: ProcessorMetrics = request.app.state.processor_metrics
    return metrics


ProcessorsDep = Annotated[ProcessorAdapter, Depends(get_processors)]
PaymentRouterDep = Annotated[PaymentRouter, Depends(get_payment_router)]
ProcessorMetricsDep = Annotated[ProcessorMetrics, Depends(get_processor_metrics)]


@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses={
        200: {"model": PaymentOut, "description": "Repeated request: the existing payment"},
        404: {"description": "Unknown order or card profile"},
        409: {"description": "Key reused with other details, or the order already has a payment"},
    },
)
async def create_payment(
    body: PaymentCreate,
    idempotency_key: IdempotencyKey,
    session: SessionDep,
    processors: ProcessorsDep,
    payment_router: PaymentRouterDep,
    metrics: ProcessorMetricsDep,
    response: Response,
) -> PaymentOut:
    """Pay for an order. Repeating a request returns the same payment and never charges again.

    If "status" is PROCESSING or UNKNOWN, the result is not known yet: check the address in the
    Location header later.
    """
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

    # A repeat may find a payment that was saved but never started, so it is started here too.
    # Its ID is noted first, because a rollback makes the session forget the payment's values.
    payment_id = payment.id
    if payment.status == PaymentStatus.PENDING:
        await execution.execute_payment(session, processors, payment_router, metrics, payment_id)

    if not created:
        response.status_code = status.HTTP_200_OK
    # Where to check this payment's status later.
    response.headers["Location"] = f"/api/v1/payments/{payment_id}"
    return await _load_payment(session, payment_id)


@router.get("/{payment_id}", responses={404: {"description": "Unknown payment"}})
async def get_payment(payment_id: UUID, session: SessionDep) -> PaymentOut:
    return await _load_payment(session, payment_id)


@router.get(
    "/{payment_id}/attempts",
    response_model=list[PaymentAttemptOut],
    responses={404: {"description": "Unknown payment"}},
)
async def list_payment_attempts(payment_id: UUID, session: SessionDep) -> Sequence[PaymentAttempt]:
    """Each time we asked a processor to charge, oldest first."""
    await _ensure_payment_exists(session, payment_id)
    return (
        await session.scalars(
            select(PaymentAttempt)
            .where(PaymentAttempt.payment_id == payment_id)
            .order_by(PaymentAttempt.attempt_number)
        )
    ).all()


@router.get(
    "/{payment_id}/routing",
    response_model=list[RoutingDecisionOut],
    responses={404: {"description": "Unknown payment"}},
)
async def list_routing_decisions(
    payment_id: UUID, session: SessionDep
) -> Sequence[RoutingDecision]:
    """Why the payment went to its processor, oldest decision first."""
    await _ensure_payment_exists(session, payment_id)
    return (
        await session.scalars(
            select(RoutingDecision)
            .where(RoutingDecision.payment_id == payment_id)
            .order_by(RoutingDecision.created_at)
        )
    ).all()


@router.get(
    "/{payment_id}/events",
    response_model=list[PaymentEventOut],
    responses={404: {"description": "Unknown payment"}},
)
async def list_payment_events(payment_id: UUID, session: SessionDep) -> Sequence[PaymentEvent]:
    """The payment's history, oldest first."""
    await _ensure_payment_exists(session, payment_id)
    return (
        await session.scalars(
            select(PaymentEvent)
            .where(PaymentEvent.payment_id == payment_id)
            .order_by(PaymentEvent.id)
        )
    ).all()


async def _ensure_payment_exists(session: AsyncSession, payment_id: UUID) -> None:
    if await session.get(Payment, payment_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")


async def _load_payment(session: AsyncSession, payment_id: UUID) -> PaymentOut:
    attempt_count = (
        select(func.count())
        .where(PaymentAttempt.payment_id == Payment.id)
        .correlate(Payment)
        .scalar_subquery()
    )
    row = (
        await session.execute(
            select(Payment, Processor.name, attempt_count)
            .outerjoin(Processor, Processor.id == Payment.selected_processor_id)
            .where(Payment.id == payment_id)
            # Replace what the session remembers with what the database says now.
            .execution_options(populate_existing=True)
        )
    ).one_or_none()
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")
    payment, processor_name, attempts = row
    return PaymentOut(
        payment_id=payment.id,
        order_id=payment.order_id,
        card_profile_id=payment.card_profile_id,
        amount_minor=payment.amount_minor,
        currency=payment.currency,
        status=payment.status,
        processor=processor_name,
        attempt_count=attempts,
        failure_code=payment.failure_code,
        requires_manual_review=payment.requires_manual_review,
        created_at=payment.created_at,
        updated_at=payment.updated_at,
        completed_at=payment.completed_at,
    )
