from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.domain.attempt_state import AttemptStatus
from app.domain.payment_state import PaymentStatus


class PaymentCreate(BaseModel):
    """There is no amount: it comes from the saved order. Any extra field is refused."""

    model_config = ConfigDict(extra="forbid")

    order_id: UUID
    card_profile_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$", examples=["NP-01"])


class PaymentOut(BaseModel):
    payment_id: UUID
    order_id: UUID
    card_profile_id: str
    amount_minor: int
    currency: str
    status: PaymentStatus
    # The name of the processor used, once one has been chosen.
    processor: str | None
    attempt_count: int
    failure_code: str | None
    requires_manual_review: bool
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None


class PaymentAttemptOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    # "validation_alias" is the name to read from the database object.
    attempt_id: UUID = Field(validation_alias="id")
    attempt_number: int
    processor_id: str
    processor_transaction_id: str | None
    status: AttemptStatus
    failure_code: str | None
    failure_category: str | None
    latency_ms: int | None
    started_at: datetime
    completed_at: datetime | None


class RoutingDecisionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    routing_policy: str
    eligible_processor_ids: list[str]
    # Every reason for each excluded processor.
    excluded_processors: dict[str, list[str]]
    # Empty if no processor could take the payment.
    selected_processor_id: str | None
    scores: dict[str, Any] | None
    created_at: datetime


class PaymentEventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    attempt_id: UUID | None
    event_type: str
    previous_state: PaymentStatus | None
    new_state: PaymentStatus
    metadata: dict[str, Any] = Field(validation_alias="details")
    created_at: datetime
