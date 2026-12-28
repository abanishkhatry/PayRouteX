from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base
from app.domain.payment_state import PaymentStatus

KNOWN_STATUSES = "('PENDING', 'PROCESSING', 'UNKNOWN', 'RECONCILING', 'SUCCEEDED', 'FAILED')"


class Payment(Base):
    """Where a payment stands now. PaymentEvent records how it got there."""

    __tablename__ = "payments"
    __table_args__ = (
        CheckConstraint("amount_minor > 0", name="amount_positive"),
        CheckConstraint("currency ~ '^[A-Z]{3}$'", name="currency_code"),
        CheckConstraint(f"status IN {KNOWN_STATUSES}", name="status_known"),
        CheckConstraint("version > 0", name="version_positive"),
        # Finished payments have a completion time, and unfinished ones do not.
        CheckConstraint(
            "(status IN ('SUCCEEDED', 'FAILED')) = (completed_at IS NOT NULL)",
            name="completed_at_matches_status",
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    # Unique: an order can never have two payments, even if our code has a bug.
    order_id: Mapped[UUID] = mapped_column(ForeignKey("orders.id"), unique=True)
    card_profile_id: Mapped[str] = mapped_column(String(32), ForeignKey("card_profiles.id"))
    amount_minor: Mapped[int]
    currency: Mapped[str] = mapped_column(String(3))
    status: Mapped[str] = mapped_column(String(20), default=PaymentStatus.PENDING)
    # Goes up with every change. An update only applies if the version is still the one it read,
    # so two workers cannot overwrite each other.
    version: Mapped[int] = mapped_column(default=1)
    failure_code: Mapped[str | None] = mapped_column(String(64))
    requires_manual_review: Mapped[bool] = mapped_column(default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class IdempotencyRecord(Base):
    """A request key we have already seen, and the payment it created."""

    __tablename__ = "idempotency_records"
    # Of two identical requests arriving together, Postgres lets only one insert its key.
    __table_args__ = (UniqueConstraint("merchant_id", "idempotency_key"),)

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    merchant_id: Mapped[str] = mapped_column(String(64))
    idempotency_key: Mapped[str] = mapped_column(String(255))
    # SHA-256 of the request details. Same key with a different fingerprint is a conflict.
    request_fingerprint: Mapped[str] = mapped_column(String(64))
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PaymentEvent(Base):
    """One entry in a payment's history. A trigger, created in migration 0004, makes Postgres
    refuse to change or delete entries."""

    __tablename__ = "payment_events"
    __table_args__ = (
        CheckConstraint(f"previous_state IN {KNOWN_STATUSES}", name="previous_state_known"),
        CheckConstraint(f"new_state IN {KNOWN_STATUSES}", name="new_state_known"),
    )

    # A counting number, not a UUID: entries saved together share a time, so this keeps the order.
    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"), index=True)
    event_type: Mapped[str] = mapped_column(String(64))
    # Empty for the first entry.
    previous_state: Mapped[str | None] = mapped_column(String(20))
    new_state: Mapped[str] = mapped_column(String(20))
    # The column is called "metadata", but SQLAlchemy reserves that name on its classes.
    details: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, default=dict, server_default=text("'{}'")
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
