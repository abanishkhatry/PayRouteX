from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.models.order import OrderStatus


class OrderCreate(BaseModel):
    """What a customer may send. There is no price, and "forbid" rejects any extra field."""

    model_config = ConfigDict(extra="forbid")

    product_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$", examples=["latte"])
    quantity: int = Field(ge=1, le=10, examples=[2])


class OrderOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    product_id: str
    quantity: int
    amount_minor: int
    currency: str
    status: OrderStatus
    created_at: datetime
    updated_at: datetime
