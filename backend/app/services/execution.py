"""Charges a payment that has been created, through one processor.

Two separate transactions, with the call to the processor between them:
1. _claim saves what we are about to do.
2. _record saves what happened.

If we crash in between, the payment is left at PROCESSING, which means "may have charged".
"""

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.attempt_state import (
    AttemptStatus,
    ensure_attempt_can_transition,
    is_attempt_final,
)
from app.domain.payment_state import PaymentStatus, ensure_can_transition, is_final
from app.domain.routing import (
    PaymentProfile,
    PaymentRouter,
    ProcessorProfile,
    ProcessorStats,
    Route,
    RoutingRules,
)
from app.models import (
    CardProfile,
    Order,
    OrderStatus,
    Payment,
    PaymentAttempt,
    PaymentEvent,
    Processor,
    RoutingDecision,
    RoutingSettings,
)
from app.processors.adapter import Charge, ChargeOutcome, ChargeResult, ProcessorAdapter
from app.services.processor_metrics import ProcessorMetrics

logger = logging.getLogger(__name__)

STATUS_CHANGED = "STATUS_CHANGED"
NO_ELIGIBLE_PROCESSOR = "NO_ELIGIBLE_PROCESSOR"
CARD_DECLINED = "CARD_DECLINED"

# What each reply from a processor means for the attempt and for the payment.
_RESULTS = {
    ChargeOutcome.APPROVED: (AttemptStatus.SUCCEEDED, PaymentStatus.SUCCEEDED),
    ChargeOutcome.DECLINED: (AttemptStatus.DECLINED, PaymentStatus.FAILED),
    # Trying another processor would be safe here. Milestone 5 adds that.
    ChargeOutcome.NOT_CHARGED: (AttemptStatus.FAILED_NO_CHARGE, PaymentStatus.FAILED),
    ChargeOutcome.UNKNOWN: (AttemptStatus.UNKNOWN, PaymentStatus.UNKNOWN),
}

_ORDER_STATUS = {
    PaymentStatus.SUCCEEDED: OrderStatus.PAID,
    PaymentStatus.FAILED: OrderStatus.PAYMENT_FAILED,
}


@dataclass(frozen=True)
class _Claim:
    """What this request needs to remember while it calls the processor."""

    payment_id: UUID
    order_id: UUID
    version: int
    attempt_id: UUID
    processor_id: str
    charge: Charge


async def execute_payment(
    session: AsyncSession,
    processors: ProcessorAdapter,
    payment_router: PaymentRouter,
    metrics: ProcessorMetrics,
    payment_id: UUID,
) -> None:
    """Charge a PENDING payment. Does nothing if another request got to it first."""
    rules, available = await _load_routing(session)
    stats = None
    if rules.uses_stats:
        stats = await metrics.read([processor.id for processor in available])
    claim = await _claim(session, payment_router, rules, available, stats, payment_id)
    if claim is None:
        return
    # No transaction is open here, so a slow processor does not hold a database connection.
    await metrics.started(claim.processor_id, claim.attempt_id)
    result = await processors.authorize(claim.processor_id, claim.charge)
    # The payment's result is saved first. Measuring is less important and may fail.
    await _record(session, claim, result)
    await metrics.finished(claim.processor_id, claim.attempt_id, result)


async def _claim(
    session: AsyncSession,
    payment_router: PaymentRouter,
    rules: RoutingRules,
    available: Sequence[ProcessorProfile],
    stats: Mapping[str, ProcessorStats] | None,
    payment_id: UUID,
) -> _Claim | None:
    payment, card = (
        await session.execute(
            select(Payment, CardProfile)
            .join(CardProfile, CardProfile.id == Payment.card_profile_id)
            .where(Payment.id == payment_id)
        )
    ).one()
    if payment.status != PaymentStatus.PENDING:
        await session.rollback()
        return None

    route = payment_router.route(
        rules,
        PaymentProfile(
            issuer_country=card.issuer_country,
            network=card.network,
            currency=payment.currency,
            amount_minor=payment.amount_minor,
        ),
        available,
        stats,
    )
    decision = _decision(payment, route)
    processor_id = decision.selected_processor_id
    if processor_id is None:
        failed = await _change_status(
            session,
            payment_id=payment.id,
            order_id=payment.order_id,
            version=payment.version,
            current=PaymentStatus.PENDING,
            new=PaymentStatus.FAILED,
            details={"reason": NO_ELIGIBLE_PROCESSOR},
            failure_code=NO_ELIGIBLE_PROCESSOR,
        )
        if not failed:
            await session.rollback()
            return None
        session.add(decision)
        await session.commit()
        return None

    attempt_id = uuid4()
    attempt = PaymentAttempt(
        id=attempt_id,
        payment_id=payment.id,
        attempt_number=1,
        processor_id=processor_id,
        processor_request_key=str(attempt_id),
        status=AttemptStatus.DISPATCHING,
    )
    claimed = await _change_status(
        session,
        payment_id=payment.id,
        order_id=payment.order_id,
        version=payment.version,
        current=PaymentStatus.PENDING,
        new=PaymentStatus.PROCESSING,
        attempt=attempt,
        details={"processor_id": processor_id, "attempt_number": 1},
        selected_processor_id=processor_id,
    )
    if not claimed:
        await session.rollback()
        return None
    # Added only now, so a request that loses the race leaves no decision behind.
    session.add(decision)
    # Must be saved before the processor is called.
    await session.commit()
    return _Claim(
        payment_id=payment.id,
        order_id=payment.order_id,
        version=payment.version + 1,
        attempt_id=attempt_id,
        processor_id=processor_id,
        charge=Charge(
            request_key=attempt.processor_request_key,
            amount_minor=payment.amount_minor,
            currency=payment.currency,
            issuer_country=card.issuer_country,
            network=card.network,
        ),
    )


async def _load_routing(session: AsyncSession) -> tuple[RoutingRules, list[ProcessorProfile]]:
    """Read for every payment, so an operator's change applies to the next one."""
    rules = (await session.scalars(select(RoutingSettings))).one().rules()
    processors = (await session.scalars(select(Processor).order_by(Processor.id))).all()
    # Ends the transaction, so none is open while we wait for Redis.
    await session.commit()
    return rules, [
        ProcessorProfile(
            id=processor.id,
            enabled=processor.enabled,
            countries=frozenset(processor.supported_countries),
            networks=frozenset(processor.supported_networks),
            currencies=frozenset(processor.supported_currencies),
            base_fee_minor=processor.base_fee_minor,
            percentage_fee=processor.percentage_fee,
            max_concurrency=processor.max_concurrency,
        )
        for processor in processors
    ]


def _decision(payment: Payment, route: Route) -> RoutingDecision:
    return RoutingDecision(
        payment_id=payment.id,
        routing_policy=route.policy,
        eligible_processor_ids=list(route.eligibility.eligible),
        excluded_processors={
            processor_id: list(reasons)
            for processor_id, reasons in route.eligibility.excluded.items()
        },
        selected_processor_id=route.selected,
        scores=route.scores,
    )


async def _record(session: AsyncSession, claim: _Claim, result: ChargeResult) -> None:
    attempt_status, payment_status = _RESULTS[result.outcome]
    failure_code = CARD_DECLINED if result.outcome is ChargeOutcome.DECLINED else result.reason
    details = {"processor_id": claim.processor_id}
    if failure_code is not None:
        details["reason"] = failure_code

    ensure_attempt_can_transition(AttemptStatus.DISPATCHING, attempt_status)
    attempt_saved = await session.scalar(
        update(PaymentAttempt)
        .where(
            PaymentAttempt.id == claim.attempt_id,
            PaymentAttempt.status == AttemptStatus.DISPATCHING,
        )
        .values(
            status=attempt_status,
            processor_transaction_id=result.transaction_id,
            failure_code=failure_code,
            failure_category=_failure_category(result),
            latency_ms=result.latency_ms,
            response_metadata={"http_status": result.http_status},
            completed_at=func.now() if is_attempt_final(attempt_status) else None,
        )
        .returning(PaymentAttempt.id)
    )
    payment_saved = attempt_saved is not None and await _change_status(
        session,
        payment_id=claim.payment_id,
        order_id=claim.order_id,
        version=claim.version,
        current=PaymentStatus.PROCESSING,
        new=payment_status,
        attempt_id=claim.attempt_id,
        details=details,
        failure_code=failure_code if payment_status is PaymentStatus.FAILED else None,
    )
    if not payment_saved:
        # Someone else has dealt with this payment since. A late result must not change it.
        await session.rollback()
        logger.warning("Ignored a late result %s for payment %s", result.outcome, claim.payment_id)
        return
    await session.commit()


def _failure_category(result: ChargeResult) -> str | None:
    if result.outcome is ChargeOutcome.APPROVED:
        return None
    if result.outcome is ChargeOutcome.UNKNOWN:
        return "AMBIGUOUS"
    if result.outcome is ChargeOutcome.DECLINED or result.reason == "PERMANENTLY_REFUSED":
        return "PERMANENT"
    return "TRANSIENT"


async def _change_status(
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
            event_type=STATUS_CHANGED,
            previous_state=current,
            new_state=new,
            details=details,
        )
    )
    await session.flush()
    return True
