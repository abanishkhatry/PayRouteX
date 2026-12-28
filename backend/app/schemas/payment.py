from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.domain.payment_state import PaymentStatus


class PaymentCreate(BaseModel):
    """There is no amount: it comes from the saved order. Any extra field is refused."""

    model_config = ConfigDict(extra="forbid")

    order_id: UUID
    card_profile_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$", examples=["NP-01"])


class PaymentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    # "validation_alias" is the name to read from the Payment object.
    payment_id: UUID = Field(validation_alias="id")
    order_id: UUID
    card_profile_id: str
    amount_minor: int
    currency: str
    status: PaymentStatus
    failure_code: str | None
    requires_manual_review: bool
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None


class PaymentEventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_type: str
    previous_state: PaymentStatus | None
    new_state: PaymentStatus
    metadata: dict[str, Any] = Field(validation_alias="details")
    created_at: datetime
