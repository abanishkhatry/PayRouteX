from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    ARRAY,
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base
from app.domain.attempt_state import AttemptStatus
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
    # The processor used most recently. Empty until one is chosen.
    selected_processor_id: Mapped[str | None] = mapped_column(
        String(32), ForeignKey("processors.id")
    )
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


class PaymentAttempt(Base):
    """One try at charging a payment through one processor."""

    __tablename__ = "payment_attempts"
    __table_args__ = (
        UniqueConstraint("payment_id", "attempt_number"),
        UniqueConstraint("processor_id", "processor_request_key"),
        # Prevents double charging, even if our code has a bug: a payment can have only one
        # attempt that has charged or still might. Only attempts known not to have charged
        # are left out, so any status added later is treated as unsafe.
        Index(
            "uq_payment_attempts_one_that_may_charge",
            "payment_id",
            unique=True,
            postgresql_where=text("status NOT IN ('DECLINED', 'FAILED_NO_CHARGE')"),
        ),
        CheckConstraint("attempt_number > 0", name="attempt_number_positive"),
        CheckConstraint("latency_ms >= 0", name="latency_not_negative"),
        CheckConstraint(
            "status IN ('CREATED', 'DISPATCHING', 'UNKNOWN', 'SUCCEEDED', 'DECLINED',"
            " 'FAILED_NO_CHARGE')",
            name="status_known",
        ),
        CheckConstraint(
            "(status IN ('SUCCEEDED', 'DECLINED', 'FAILED_NO_CHARGE'))"
            " = (completed_at IS NOT NULL)",
            name="completed_at_matches_status",
        ),
        CheckConstraint(
            "num_nonnulls(lease_owner, lease_expires_at)"
            " = CASE WHEN status = 'DISPATCHING' THEN 2 ELSE 0 END",
            name="lease_only_while_dispatching",
        ),
        # For finding expired leases quickly.
        Index(
            "ix_payment_attempts_lease_expires_at",
            "lease_expires_at",
            postgresql_where=text("status = 'DISPATCHING'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"))
    # 1 for the first try, 2 for the second, and so on.
    attempt_number: Mapped[int]
    processor_id: Mapped[str] = mapped_column(String(32), ForeignKey("processors.id"))
    # The key we send. Asking again with it can never charge twice.
    processor_request_key: Mapped[str] = mapped_column(String(64))
    # The processor's own ID for the charge, once it tells us.
    processor_transaction_id: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(20), default=AttemptStatus.CREATED)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    failure_code: Mapped[str | None] = mapped_column(String(64))
    failure_category: Mapped[str | None] = mapped_column(String(32))
    # Who is calling the processor now, and when to start worrying. An expired lease means "look
    # into this". It never means that the customer was not charged.
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    latency_ms: Mapped[int | None]
    response_metadata: Mapped[dict[str, Any]] = mapped_column(
        JSONB, default=dict, server_default=text("'{}'")
    )


class RoutingDecision(Base):
    """Why a payment was sent to a processor, as things stood at that moment. A trigger, created
    in migration 0006, makes Postgres refuse to change or delete decisions."""

    __tablename__ = "routing_decisions"
    __table_args__ = (
        CheckConstraint(
            "selected_processor_id IS NULL OR selected_processor_id = ANY (eligible_processor_ids)",
            name="selected_is_eligible",
        ),
        # Nobody is selected only when nobody could take the payment.
        CheckConstraint(
            "(selected_processor_id IS NULL) = (cardinality(eligible_processor_ids) = 0)",
            name="selected_if_any_eligible",
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"), index=True)
    # The rule used to choose.
    routing_policy: Mapped[str] = mapped_column(String(32))
    eligible_processor_ids: Mapped[list[str]] = mapped_column(ARRAY(String(32)))
    # Every reason for each excluded processor, such as {"a": ["COUNTRY_NOT_SUPPORTED"]}.
    excluded_processors: Mapped[dict[str, list[str]]] = mapped_column(JSONB)
    selected_processor_id: Mapped[str | None] = mapped_column(
        String(32), ForeignKey("processors.id")
    )
    # Empty for policies that do not score processors.
    scores: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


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
    # Set when the event is about one attempt.
    attempt_id: Mapped[UUID | None] = mapped_column(ForeignKey("payment_attempts.id"))
    event_type: Mapped[str] = mapped_column(String(64))
    # Empty for the first entry.
    previous_state: Mapped[str | None] = mapped_column(String(20))
    new_state: Mapped[str] = mapped_column(String(20))
    # The column is called "metadata", but SQLAlchemy reserves that name on its classes.
    details: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, default=dict, server_default=text("'{}'")
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
