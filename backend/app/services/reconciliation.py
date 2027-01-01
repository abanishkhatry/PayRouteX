"""Finds out what happened to an UNKNOWN payment, and settles it.

Like charging, this is two transactions with the call to the processor between them:
1. _claim_job saves that we are looking into it.
2. Then we save the answer, or that we must ask again later.

Looking up never charges anyone. Sending the charge again is safe too, because the processor
allows only one charge per key. Going to another processor is allowed only once the first one has
confirmed that it did not charge.

app/workers/reconciler.py runs this.
"""

import logging
import random
from dataclasses import dataclass, replace
from datetime import timedelta
from uuid import UUID

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payment_state import PaymentStatus
from app.domain.routing import PaymentProfile
from app.models import CardProfile, JobStatus, Payment, PaymentAttempt, ReconciliationJob
from app.processors.adapter import COULD_NOT_CONNECT, ChargeOutcome, ChargeResult
from app.services.execution import Claim, PaymentTools, call_processors, save_result
from app.services.leases import LEASE_EXPIRED, LeaseTerms
from app.services.payment_status import change_payment_status, tell_workers

logger = logging.getLogger(__name__)

NO_RECORD = "NO_RECORD"


@dataclass(frozen=True)
class ReconciliationRules:
    # We may charge only this long after the original attempt.
    late_charge_limit_seconds: float = 600
    # After each check without an answer we wait twice as long, up to the longest wait.
    first_wait_seconds: float = 30
    longest_wait_seconds: float = 900
    # After this many checks, a person must look.
    max_checks: int = 9

    def wait_seconds(self, checks: int) -> float:
        """How long to wait after this many checks. Varies by 10%, so that payments that became
        unclear together do not all ask at the same moment."""
        wait = min(self.first_wait_seconds * 2 ** (checks - 1), self.longest_wait_seconds)
        return wait * random.uniform(0.9, 1.1)


_IS_DUE = or_(
    and_(
        ReconciliationJob.status == JobStatus.PENDING,
        ReconciliationJob.next_attempt_at <= func.now(),
    ),
    # The worker that had it probably crashed. Asking twice does no harm.
    and_(
        ReconciliationJob.status == JobStatus.RUNNING,
        ReconciliationJob.lease_expires_at <= func.now(),
    ),
)


@dataclass(frozen=True)
class _ClaimedJob:
    id: UUID
    claim: Claim
    checks_before: int
    # Whether it is still soon enough to charge the customer.
    may_charge: bool


async def reconcile(
    session: AsyncSession, tools: PaymentTools, job_id: UUID, rules: ReconciliationRules
) -> bool:
    """Returns False if there is nothing to do now, for example because someone else has the job."""
    job = await _claim_job(session, tools.lease, job_id, rules)
    if job is None:
        return False
    result = await _find_out(tools, job)
    if result.outcome is ChargeOutcome.UNKNOWN:
        await _ask_again_later(session, job, result.reason, rules)
        return True
    next_claim = await save_result(session, tools, job.claim, result, may_charge=job.may_charge)
    await call_processors(session, tools, next_claim)
    return True


async def _claim_job(
    session: AsyncSession, lease: LeaseTerms, job_id: UUID, rules: ReconciliationRules
) -> _ClaimedJob | None:
    # The payment is locked before the job, as everywhere else. With different orders, two workers
    # could each hold what the other one needs.
    payment = await session.scalar(
        select(Payment)
        .join(ReconciliationJob, ReconciliationJob.payment_id == Payment.id)
        .where(ReconciliationJob.id == job_id)
        .with_for_update(of=Payment, skip_locked=True)
        .execution_options(populate_existing=True)
    )
    if payment is None:
        await session.rollback()
        return None
    # Read only now that the payment is ours, so nobody can change it after this.
    job = await session.scalar(
        select(ReconciliationJob)
        .where(ReconciliationJob.id == job_id, _IS_DUE)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if job is None:
        await session.rollback()
        return None

    version = payment.version
    if job.status == JobStatus.RUNNING:
        # Ends the other worker's claim. Its answer, if it ever comes, no longer fits the version.
        give_up = job.retry_count + 1 >= rules.max_checks
        if not await _change(
            session,
            payment,
            job,
            version,
            PaymentStatus.RECONCILING,
            PaymentStatus.UNKNOWN,
            requires_manual_review=give_up,
        ):
            return None
        version += 1
        job.retry_count += 1
        job.last_error = LEASE_EXPIRED
        if give_up:
            # Perhaps this job is what makes the workers crash.
            await _ask_a_person(session, job)
            return None
    if not await _change(
        session,
        payment,
        job,
        version,
        PaymentStatus.UNKNOWN,
        PaymentStatus.RECONCILING,
        requires_manual_review=False,
    ):
        return None
    job.status = JobStatus.RUNNING
    job.lease_owner = lease.owner
    job.lease_expires_at = func.now() + timedelta(seconds=lease.seconds)

    attempts = (
        await session.execute(
            select(
                PaymentAttempt.id,
                PaymentAttempt.processor_id,
                PaymentAttempt.started_at
                >= func.now() - timedelta(seconds=rules.late_charge_limit_seconds),
            )
            .where(PaymentAttempt.payment_id == payment.id)
            .order_by(PaymentAttempt.attempt_number)
        )
    ).all()
    card = await session.get_one(CardProfile, payment.card_profile_id)
    claimed = _ClaimedJob(
        id=job.id,
        checks_before=job.retry_count,
        claim=Claim(
            payment_id=payment.id,
            order_id=payment.order_id,
            version=version + 1,
            profile=PaymentProfile(
                issuer_country=card.issuer_country,
                network=card.network,
                currency=payment.currency,
                amount_minor=payment.amount_minor,
            ),
            # Nothing follows an unclear attempt, so it is always the last one.
            attempt_id=job.attempt_id,
            tried=tuple(processor_id for _, processor_id, _ in attempts),
            status=PaymentStatus.RECONCILING,
        ),
        may_charge=attempts[-1][2],
    )
    await session.commit()
    return claimed


async def _change(
    session: AsyncSession,
    payment: Payment,
    job: ReconciliationJob,
    version: int,
    current: PaymentStatus,
    new: PaymentStatus,
    *,
    requires_manual_review: bool,
) -> bool:
    details = {"job_id": str(job.id)}
    if new is PaymentStatus.UNKNOWN:
        details["reason"] = LEASE_EXPIRED
    changed = await change_payment_status(
        session,
        payment_id=payment.id,
        order_id=payment.order_id,
        version=version,
        current=current,
        new=new,
        attempt_id=job.attempt_id,
        details=details,
        requires_manual_review=requires_manual_review,
    )
    if not changed:
        logger.error("Job %s does not match its payment", job.id)
        await session.rollback()
    return changed


async def _find_out(tools: PaymentTools, job: _ClaimedJob) -> ChargeResult:
    """UNKNOWN if we still cannot say."""
    claim = job.claim
    recorded = await tools.processors.look_up(claim.processor_id, claim.charge)
    if recorded is not None:
        return recorded
    if not job.may_charge:
        return ChargeResult(ChargeOutcome.UNKNOWN, 0, reason=NO_RECORD)
    # The original request may never have arrived, or may still be on its way. With the same key,
    # at most one of the two can charge.
    result = await tools.processors.authorize(claim.processor_id, claim.charge)
    if result.reason == COULD_NOT_CONNECT:
        # True for this request, but it says nothing about the original one.
        return replace(result, outcome=ChargeOutcome.UNKNOWN)
    return result


async def _ask_again_later(
    session: AsyncSession, job: _ClaimedJob, reason: str | None, rules: ReconciliationRules
) -> None:
    claim = job.claim
    checks = job.checks_before + 1
    give_up = checks >= rules.max_checks
    changed = await change_payment_status(
        session,
        payment_id=claim.payment_id,
        order_id=claim.order_id,
        version=claim.version,
        current=PaymentStatus.RECONCILING,
        # Also when we give up: we still do not know whether the customer was charged.
        new=PaymentStatus.UNKNOWN,
        attempt_id=claim.attempt_id,
        details={"processor_id": claim.processor_id, "reason": reason, "job_id": str(job.id)},
        requires_manual_review=give_up,
    )
    if not changed:
        await session.rollback()
        logger.warning("Ignored a late check of payment %s", claim.payment_id)
        return
    saved = await session.get_one(ReconciliationJob, job.id, populate_existing=True)
    saved.retry_count = checks
    saved.last_error = reason
    if give_up:
        await _ask_a_person(session, saved)
        return
    wait_seconds = rules.wait_seconds(checks)
    saved.status = JobStatus.PENDING
    saved.next_attempt_at = func.now() + timedelta(seconds=wait_seconds)
    saved.lease_owner = saved.lease_expires_at = None
    tell_workers(session, claim.payment_id, job.id, wait_seconds=wait_seconds)
    await session.commit()


async def _ask_a_person(session: AsyncSession, job: ReconciliationJob) -> None:
    job_id, checks = job.id, job.retry_count
    job.status = JobStatus.MANUAL_REVIEW
    job.lease_owner = job.lease_expires_at = None
    await session.commit()
    logger.error("Job %s has no answer after %s checks, so a person must look", job_id, checks)


class JobNotFoundError(Exception):
    pass


class JobNotWaitingError(Exception):
    """It is settled, or a worker is checking it now."""


async def check_again_now(session: AsyncSession, job_id: UUID) -> ReconciliationJob:
    """For a person who knows that the processor is back. Starts counting the checks again."""
    job = await session.get(ReconciliationJob, job_id, with_for_update=True)
    if job is None:
        raise JobNotFoundError
    if job.status not in (JobStatus.PENDING, JobStatus.MANUAL_REVIEW):
        raise JobNotWaitingError
    job.status = JobStatus.PENDING
    job.retry_count = 0
    job.next_attempt_at = func.now()
    tell_workers(session, job.payment_id, job.id)
    await session.commit()
    await session.refresh(job)
    return job
