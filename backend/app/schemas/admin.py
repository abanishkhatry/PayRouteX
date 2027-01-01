from datetime import datetime
from typing import Annotated, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.domain.routing import RoutingPolicy
from app.models import JobStatus
from app.services.circuit_breaker import BreakerState

Weight = Annotated[float, Field(ge=0, le=1)]


class Weights(BaseModel):
    """How much each thing matters in the WEIGHTED policy. Only their sizes relative to each
    other matter, so they do not have to add up to 1."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    success: Weight = Field(examples=[0.4])
    approval: Weight = Field(examples=[0.2])
    latency: Weight = Field(examples=[0.2])
    cost: Weight = Field(examples=[0.1])
    load: Weight = Field(examples=[0.1])

    @model_validator(mode="after")
    def at_least_one(self) -> Self:
        if not any((self.success, self.approval, self.latency, self.cost, self.load)):
            raise ValueError("At least one weight must be above 0")
        return self


class RoutingPolicyUpdate(BaseModel):
    """Leave out the weights to keep the current ones."""

    model_config = ConfigDict(extra="forbid")

    policy: RoutingPolicy = Field(examples=["WEIGHTED"])
    weights: Weights | None = None


class RoutingPolicyOut(BaseModel):
    policy: RoutingPolicy
    weights: Weights
    updated_at: datetime


class ProcessorOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    enabled: bool
    supported_countries: list[str]
    supported_networks: list[str]
    supported_currencies: list[str]
    base_fee_minor: int
    percentage_fee: float
    max_concurrency: int


class ReconciliationJobOut(BaseModel):
    """The investigation of one unclear attempt."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    payment_id: UUID
    attempt_id: UUID
    status: JobStatus
    # How many checks gave no answer, and why the last one did not.
    retry_count: int
    last_error: str | None
    # Only meaningful while the status is PENDING.
    next_attempt_at: datetime
    created_at: datetime
    updated_at: datetime


class ProcessorMetricsOut(BaseModel):
    """Whether new payments may go to a processor, and how it has been doing.

    Recent results only: the last 100, and at most 5 minutes old. Rates are from 0 to 1.
    Empty values mean there is nothing to work them out from."""

    circuit_breaker: BreakerState
    requests: int
    in_progress: int
    success_rate: float | None
    timeout_rate: float | None
    approval_rate: float | None
    p50_latency_ms: int | None
    p95_latency_ms: int | None
