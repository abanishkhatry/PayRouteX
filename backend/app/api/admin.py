"""For operators: see how the processors are doing and change how one is chosen. Every endpoint
needs the admin token."""

import asyncio
import logging
import secrets
from collections.abc import Sequence
from dataclasses import asdict
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.security import APIKeyHeader
from sqlalchemy import select, update

from app.api.dependencies import BreakersDep, ProcessorMetricsDep
from app.core.config import Settings
from app.core.database import SessionDep
from app.models import JobStatus, Processor, ReconciliationJob, RoutingSettings
from app.schemas.admin import (
    ProcessorMetricsOut,
    ProcessorOut,
    ReconciliationJobOut,
    RoutingPolicyOut,
    RoutingPolicyUpdate,
    Weights,
)
from app.services.reconciliation import JobNotFoundError, JobNotWaitingError, check_again_now

logger = logging.getLogger(__name__)

# auto_error=False lets us answer 401 ourselves when the header is missing.
admin_token = APIKeyHeader(name="X-Admin-Token", auto_error=False)


def require_admin(request: Request, token: Annotated[str | None, Depends(admin_token)]) -> None:
    settings: Settings = request.app.state.settings
    expected = settings.admin_token
    # Without a token in the settings, nobody gets in. compare_digest takes the same time however
    # much matches, so timing gives nothing away.
    if (
        expected is None
        or token is None
        or not secrets.compare_digest(token.encode(), expected.get_secret_value().encode())
    ):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Missing or wrong admin token")


router = APIRouter(
    prefix="/api/v1/admin",
    tags=["admin"],
    dependencies=[Depends(require_admin)],
    responses={401: {"description": "Missing or wrong admin token"}},
)


@router.get("/routing-policy")
async def get_routing_policy(session: SessionDep) -> RoutingPolicyOut:
    return _policy_out((await session.scalars(select(RoutingSettings))).one())


@router.put("/routing-policy")
async def change_routing_policy(body: RoutingPolicyUpdate, session: SessionDep) -> RoutingPolicyOut:
    """The next payment uses the new policy. Payments already being charged are not affected."""
    values: dict[str, object] = {"policy": body.policy}
    if body.weights is not None:
        for name, weight in body.weights.model_dump().items():
            values[f"{name}_weight"] = weight
    settings = (
        await session.scalars(update(RoutingSettings).values(**values).returning(RoutingSettings))
    ).one()
    await session.commit()
    logger.info("Routing policy changed", extra={"routing_policy": settings.policy})
    return _policy_out(settings)


@router.get("/processors", response_model=list[ProcessorOut])
async def list_processors(session: SessionDep) -> Sequence[Processor]:
    return (await session.scalars(select(Processor).order_by(Processor.id))).all()


@router.get(
    "/processors/{processor_id}/metrics",
    responses={
        404: {"description": "Unknown processor"},
        503: {"description": "The measurements are unavailable"},
    },
)
async def get_processor_metrics(
    processor_id: str, session: SessionDep, metrics: ProcessorMetricsDep, breakers: BreakersDep
) -> ProcessorMetricsOut:
    found = await session.scalar(select(Processor.id).where(Processor.id == processor_id))
    # Ends the transaction, so none is open while we wait for Redis.
    await session.commit()
    if found is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Processor not found")
    stats, states = await asyncio.gather(
        metrics.read([processor_id]), breakers.states([processor_id])
    )
    if stats is None or states is None:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "The measurements are unavailable right now"
        )
    return ProcessorMetricsOut(circuit_breaker=states[processor_id], **asdict(stats[processor_id]))


@router.get("/reconciliation", response_model=list[ReconciliationJobOut])
async def list_reconciliation_jobs(
    session: SessionDep,
    job_status: Annotated[JobStatus | None, Query(alias="status")] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> Sequence[ReconciliationJob]:
    """Newest first. With status=MANUAL_REVIEW, only the ones that wait for a person."""
    query = select(ReconciliationJob).order_by(ReconciliationJob.created_at.desc()).limit(limit)
    if job_status is not None:
        query = query.where(ReconciliationJob.status == job_status)
    return (await session.scalars(query)).all()


@router.post(
    "/reconciliation/{job_id}/retry",
    response_model=ReconciliationJobOut,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        404: {"description": "Unknown job"},
        409: {"description": "The job is settled, or is being checked now"},
    },
)
async def retry_reconciliation_job(job_id: UUID, session: SessionDep) -> ReconciliationJob:
    """Ask the processor again now, for example because it is working again. Nobody can simply
    declare a payment paid or failed: the answer always comes from the processor."""
    try:
        job = await check_again_now(session, job_id)
    except JobNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Job not found") from None
    except JobNotWaitingError:
        raise HTTPException(
            status.HTTP_409_CONFLICT, "The job is settled, or is being checked now"
        ) from None
    logger.info("An operator asked for another check", extra={"job_id": str(job_id)})
    return job


def _policy_out(settings: RoutingSettings) -> RoutingPolicyOut:
    rules = settings.rules()
    return RoutingPolicyOut(
        policy=rules.policy,
        weights=Weights.model_validate(rules.weights),
        updated_at=settings.updated_at,
    )
