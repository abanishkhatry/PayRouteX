"""Charges a payment that has been created.

Separate transactions, with the call to the processor between them:
1. _claim saves what we are about to do.
2. _record saves what happened. Or, if the processor surely did not charge and another one may do
   better, _fail_over saves that together with the next attempt, and we go round again.

If we crash during a call, the payment is left at PROCESSING, which means "may have charged". The
attempt's lease then runs out, and leases.py marks both as UNKNOWN.
"""

import asyncio
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.attempt_state import (
    AttemptStatus,
    ensure_attempt_can_transition,
    is_attempt_final,
)
from app.domain.failures import FailureCategory, categorize_failure
from app.domain.payment_state import PaymentStatus
from app.domain.routing import (
    ExclusionReason,
    PaymentProfile,
    PaymentRouter,
    ProcessorProfile,
    ProcessorStats,
    Route,
    RoutingRules,
)
from app.models import (
    CardProfile,
    Payment,
    PaymentAttempt,
    Processor,
    RoutingDecision,
    RoutingSettings,
)
from app.processors.adapter import Charge, ChargeOutcome, ChargeResult, ProcessorAdapter
from app.services.circuit_breaker import BreakerState, CircuitBreakers
from app.services.leases import LeaseTerms
from app.services.payment_status import change_payment_status
from app.services.processor_metrics import ProcessorMetrics

logger = logging.getLogger(__name__)

PROCESSOR_CHANGED = "PROCESSOR_CHANGED"
NO_ELIGIBLE_PROCESSOR = "NO_ELIGIBLE_PROCESSOR"
CARD_DECLINED = "CARD_DECLINED"

# What each reply from a processor means for the attempt and for the payment.
_RESULTS = {
    ChargeOutcome.APPROVED: (AttemptStatus.SUCCEEDED, PaymentStatus.SUCCEEDED),
    ChargeOutcome.DECLINED: (AttemptStatus.DECLINED, PaymentStatus.FAILED),
    # When no other processor is tried.
    ChargeOutcome.NOT_CHARGED: (AttemptStatus.FAILED_NO_CHARGE, PaymentStatus.FAILED),
    ChargeOutcome.UNKNOWN: (AttemptStatus.UNKNOWN, PaymentStatus.UNKNOWN),
}


@dataclass(frozen=True)
class PaymentTools:
    """What is needed to charge any payment. Requests and workers use the same."""

    processors: ProcessorAdapter
    payment_router: PaymentRouter
    metrics: ProcessorMetrics
    breakers: CircuitBreakers
    lease: LeaseTerms
    max_attempts: int


@dataclass(frozen=True)
class _Routing:
    """What is needed to choose a processor."""

    rules: RoutingRules
    processors: Sequence[ProcessorProfile]
    # Both are None if Redis is unavailable.
    stats: Mapping[str, ProcessorStats] | None
    breakers: Mapping[str, BreakerState] | None


@dataclass(frozen=True)
class _Pending:
    """A payment that nobody has started yet."""

    payment_id: UUID
    order_id: UUID
    version: int
    profile: PaymentProfile


@dataclass(frozen=True)
class _Choice:
    route: Route
    # The attempt this choice is for. It may hold a test place at the processor's breaker.
    attempt_id: UUID


@dataclass(frozen=True)
class Claim:
    """What we need to remember about a payment while we wait for a processor."""

    payment_id: UUID
    order_id: UUID
    version: int
    profile: PaymentProfile
    attempt_id: UUID
    # Every processor asked for this payment, in order. The last one is being asked now.
    tried: tuple[str, ...]
    # PROCESSING while charging, or RECONCILING while finding out what happened earlier.
    status: PaymentStatus = PaymentStatus.PROCESSING

    @property
    def processor_id(self) -> str:
        return self.tried[-1]

    @property
    def charge(self) -> Charge:
        return Charge(
            request_key=str(self.attempt_id),
            amount_minor=self.profile.amount_minor,
            currency=self.profile.currency,
            issuer_country=self.profile.issuer_country,
            network=self.profile.network,
        )


async def execute_payment(session: AsyncSession, tools: PaymentTools, payment_id: UUID) -> None:
    """Charge a PENDING payment. Does nothing if another request got to it first."""
    pending = await _load_pending(session, payment_id)
    if pending is None:
        return
    routing = await _load_routing(session, tools)
    choice = await _choose(tools, routing, pending.profile)
    claim = await _claim(session, pending, choice, tools.lease)
    if claim is None:
        await _give_back_test_place(tools, choice)
    await call_processors(session, tools, claim)


async def call_processors(session: AsyncSession, tools: PaymentTools, claim: Claim | None) -> None:
    """Call the processor of this claim, and others after it while that is safe."""
    while claim is not None:
        # No transaction is open here, so a slow processor does not hold a database connection.
        await tools.metrics.started(claim.processor_id, claim.attempt_id)
        result = await tools.processors.authorize(claim.processor_id, claim.charge)
        next_claim = await save_result(session, tools, claim, result)
        # The payment's result is saved first. Measuring is less important and may fail.
        await asyncio.gather(
            tools.metrics.finished(claim.processor_id, claim.attempt_id, result),
            tools.breakers.record(claim.processor_id, claim.attempt_id, result),
        )
        claim = next_claim


async def save_result(
    session: AsyncSession,
    tools: PaymentTools,
    claim: Claim,
    result: ChargeResult,
    *,
    may_charge: bool = True,
) -> Claim | None:
    """Save what happened. Returns the next claim if another processor should be called now.

    With may_charge=False, a payment that was not charged ends here.
    """
    if not (may_charge and _may_try_another(result) and len(claim.tried) < tools.max_attempts):
        await _record(session, claim, result)
        return None
    routing = await _load_routing(session, tools)
    choice = await _choose(tools, routing, claim.profile, claim.tried)
    next_claim = await _fail_over(session, claim, result, choice, tools.lease)
    if next_claim is None:
        await _give_back_test_place(tools, choice)
    return next_claim


def _may_try_another(result: ChargeResult) -> bool:
    """Only if the customer was surely not charged. Otherwise they could pay twice."""
    return categorize_failure(result.outcome, result.reason) is FailureCategory.TRANSIENT


async def _load_routing(session: AsyncSession, tools: PaymentTools) -> _Routing:
    """Read before every choice, so an operator's change applies to the next one."""
    rules = (await session.scalars(select(RoutingSettings))).one().rules()
    processors = (await session.scalars(select(Processor).order_by(Processor.id))).all()
    # Ends the transaction, so none is open while we wait for Redis.
    await session.commit()
    profiles = [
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
    ids = [profile.id for profile in profiles]
    stats, states = await asyncio.gather(tools.metrics.read(ids), tools.breakers.states(ids))
    return _Routing(rules, profiles, stats, states)


async def _load_pending(session: AsyncSession, payment_id: UUID) -> _Pending | None:
    """None if someone has started it already."""
    payment, card = (
        await session.execute(
            select(Payment, CardProfile)
            .join(CardProfile, CardProfile.id == Payment.card_profile_id)
            .where(Payment.id == payment_id)
        )
    ).one()
    await session.commit()
    if payment.status != PaymentStatus.PENDING:
        return None
    return _Pending(
        payment_id=payment.id,
        order_id=payment.order_id,
        version=payment.version,
        profile=PaymentProfile(
            issuer_country=card.issuer_country,
            network=card.network,
            currency=payment.currency,
            amount_minor=payment.amount_minor,
        ),
    )


async def _choose(
    tools: PaymentTools,
    routing: _Routing,
    profile: PaymentProfile,
    tried: Sequence[str] = (),
) -> _Choice:
    """Choose a processor. Nothing is saved yet, so changing our mind costs nothing."""
    attempt_id = uuid4()
    unavailable = _unavailable(routing, tried)
    while True:
        route = tools.payment_router.route(
            routing.rules, profile, routing.processors, routing.stats, unavailable
        )
        if (
            route.selected is None
            or routing.breakers is None
            or routing.breakers[route.selected] is not BreakerState.HALF_OPEN
            or await tools.breakers.acquire(route.selected, attempt_id)
        ):
            return _Choice(route, attempt_id)
        # Other payments took the last test places. Choose again without this processor.
        unavailable[route.selected] = [ExclusionReason.CIRCUIT_OPEN]


def _unavailable(routing: _Routing, tried: Sequence[str]) -> dict[str, list[ExclusionReason]]:
    """Why processors cannot be used at this moment."""
    unavailable: dict[str, list[ExclusionReason]] = {}
    for processor in routing.processors:
        reasons = []
        if processor.id in tried:
            reasons.append(ExclusionReason.ALREADY_TRIED)
        if routing.breakers is not None and routing.breakers[processor.id] is BreakerState.OPEN:
            reasons.append(ExclusionReason.CIRCUIT_OPEN)
        # A good guess, not a promise: payments arriving together all see the same number. The
        # processor refuses any that are too many, and they fail over.
        if (
            routing.stats is not None
            and routing.stats[processor.id].in_progress >= processor.max_concurrency
        ):
            reasons.append(ExclusionReason.AT_CAPACITY)
        if reasons:
            unavailable[processor.id] = reasons
    return unavailable


async def _give_back_test_place(tools: PaymentTools, choice: _Choice) -> None:
    """The choice will not be used, because someone else got to the payment first."""
    if choice.route.selected is not None:
        await tools.breakers.release(choice.route.selected, choice.attempt_id)


async def _claim(
    session: AsyncSession, pending: _Pending, choice: _Choice, lease: LeaseTerms
) -> Claim | None:
    """Save that we are about to call the chosen processor, or that there is none."""
    route = choice.route
    if route.selected is None:
        failed = await change_payment_status(
            session,
            payment_id=pending.payment_id,
            order_id=pending.order_id,
            version=pending.version,
            current=PaymentStatus.PENDING,
            new=PaymentStatus.FAILED,
            details={"reason": NO_ELIGIBLE_PROCESSOR},
            failure_code=NO_ELIGIBLE_PROCESSOR,
        )
        if not failed:
            await session.rollback()
            return None
        session.add(_decision(pending.payment_id, route))
        await session.commit()
        return None

    attempt = _new_attempt(choice.attempt_id, pending.payment_id, 1, route.selected, lease)
    claimed = await change_payment_status(
        session,
        payment_id=pending.payment_id,
        order_id=pending.order_id,
        version=pending.version,
        current=PaymentStatus.PENDING,
        new=PaymentStatus.PROCESSING,
        attempt=attempt,
        details={"processor_id": route.selected, "attempt_number": 1},
        selected_processor_id=route.selected,
    )
    if not claimed:
        await session.rollback()
        return None
    # Added only now, so a request that loses the race leaves no decision behind.
    session.add(_decision(pending.payment_id, route))
    # Must be saved before the processor is called.
    await session.commit()
    return Claim(
        payment_id=pending.payment_id,
        order_id=pending.order_id,
        version=pending.version + 1,
        profile=pending.profile,
        attempt_id=attempt.id,
        tried=(route.selected,),
    )


async def _fail_over(
    session: AsyncSession,
    claim: Claim,
    result: ChargeResult,
    choice: _Choice,
    lease: LeaseTerms,
) -> Claim | None:
    """Save that this processor did not charge, and move to the chosen one if any is left.

    All in one transaction, so a crash cannot leave the payment between two processors.
    """
    if not await _save_attempt(session, claim, result):
        await _ignore_late_result(session, claim, result)
        return None
    route = choice.route
    if route.selected is None:
        changed = await change_payment_status(
            session,
            payment_id=claim.payment_id,
            order_id=claim.order_id,
            version=claim.version,
            current=claim.status,
            new=PaymentStatus.FAILED,
            attempt_id=claim.attempt_id,
            details={"processor_id": claim.processor_id, "reason": result.reason},
            failure_code=result.reason,
        )
        if not changed:
            await _ignore_late_result(session, claim, result)
            return None
        session.add(_decision(claim.payment_id, route))
        await session.commit()
        return None

    attempt = _new_attempt(
        choice.attempt_id, claim.payment_id, len(claim.tried) + 1, route.selected, lease
    )
    changed = await change_payment_status(
        session,
        payment_id=claim.payment_id,
        order_id=claim.order_id,
        version=claim.version,
        current=claim.status,
        new=PaymentStatus.PROCESSING,
        event_type=PROCESSOR_CHANGED,
        attempt=attempt,
        details={
            "processor_id": route.selected,
            "attempt_number": attempt.attempt_number,
            "previous_processor_id": claim.processor_id,
            "reason": result.reason,
        },
        selected_processor_id=route.selected,
    )
    if not changed:
        await _ignore_late_result(session, claim, result)
        return None
    session.add(_decision(claim.payment_id, route))
    # Must be saved before the next processor is called.
    await session.commit()
    return replace(
        claim,
        version=claim.version + 1,
        attempt_id=attempt.id,
        tried=(*claim.tried, route.selected),
        status=PaymentStatus.PROCESSING,
    )


def _new_attempt(
    attempt_id: UUID,
    payment_id: UUID,
    attempt_number: int,
    processor_id: str,
    lease: LeaseTerms,
) -> PaymentAttempt:
    return PaymentAttempt(
        id=attempt_id,
        payment_id=payment_id,
        attempt_number=attempt_number,
        processor_id=processor_id,
        # Matches Claim.charge.
        processor_request_key=str(attempt_id),
        status=AttemptStatus.DISPATCHING,
        lease_owner=lease.owner,
        # Postgres works this out, so every lease uses the same clock.
        lease_expires_at=func.now() + timedelta(seconds=lease.seconds),
    )


def _decision(payment_id: UUID, route: Route) -> RoutingDecision:
    return RoutingDecision(
        payment_id=payment_id,
        routing_policy=route.policy,
        eligible_processor_ids=list(route.eligibility.eligible),
        excluded_processors={
            processor_id: list(reasons)
            for processor_id, reasons in route.eligibility.excluded.items()
        },
        selected_processor_id=route.selected,
        scores=route.scores,
    )


async def _record(session: AsyncSession, claim: Claim, result: ChargeResult) -> None:
    """Save a result that ends the payment, or leaves it UNKNOWN."""
    payment_status = _RESULTS[result.outcome][1]
    failure_code = _failure_code(result)
    details = {"processor_id": claim.processor_id}
    if failure_code is not None:
        details["reason"] = failure_code

    saved = await _save_attempt(session, claim, result) and await change_payment_status(
        session,
        payment_id=claim.payment_id,
        order_id=claim.order_id,
        version=claim.version,
        current=claim.status,
        new=payment_status,
        attempt_id=claim.attempt_id,
        details=details,
        failure_code=failure_code if payment_status is PaymentStatus.FAILED else None,
    )
    if not saved:
        await _ignore_late_result(session, claim, result)
        return
    await session.commit()


def _failure_code(result: ChargeResult) -> str | None:
    return CARD_DECLINED if result.outcome is ChargeOutcome.DECLINED else result.reason


async def _save_attempt(session: AsyncSession, claim: Claim, result: ChargeResult) -> bool:
    """Does not commit. Returns False if the attempt already has a result.

    Being later than the lease is fine, as long as nobody has acted on that yet.
    """
    current = AttemptStatus.DISPATCHING
    about_the_call = {
        "latency_ms": result.latency_ms,
        "response_metadata": {"http_status": result.http_status},
    }
    if claim.status is PaymentStatus.RECONCILING:
        current = AttemptStatus.UNKNOWN
        # Keep what we saved about the original call.
        about_the_call = {}
    new = _RESULTS[result.outcome][0]
    ensure_attempt_can_transition(current, new)
    saved = await session.scalar(
        update(PaymentAttempt)
        .where(PaymentAttempt.id == claim.attempt_id, PaymentAttempt.status == current)
        .values(
            status=new,
            processor_transaction_id=result.transaction_id,
            failure_code=_failure_code(result),
            failure_category=categorize_failure(result.outcome, result.reason),
            completed_at=func.now() if is_attempt_final(new) else None,
            lease_owner=None,
            lease_expires_at=None,
            **about_the_call,
        )
        .returning(PaymentAttempt.id)
    )
    return saved is not None


async def _ignore_late_result(session: AsyncSession, claim: Claim, result: ChargeResult) -> None:
    """Someone else has dealt with this payment since. A late result must not change it."""
    await session.rollback()
    logger.warning("Ignored a late result %s for payment %s", result.outcome, claim.payment_id)
