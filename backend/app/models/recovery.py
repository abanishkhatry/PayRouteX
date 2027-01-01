"""Work that is left after a payment request has ended."""

from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, String, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class JobStatus(StrEnum):
    # Waiting until next_attempt_at.
    PENDING = "PENDING"
    # A worker is asking the processor now.
    RUNNING = "RUNNING"
    # We know what happened, and the payment says so.
    RESOLVED = "RESOLVED"
    # We asked many times without an answer, so a person must look.
    MANUAL_REVIEW = "MANUAL_REVIEW"


class ReconciliationJob(Base):
    """A reminder to ask the processor what happened to one unclear attempt."""

    __tablename__ = "reconciliation_jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'RUNNING', 'RESOLVED', 'MANUAL_REVIEW')", name="status_known"
        ),
        CheckConstraint("retry_count >= 0", name="retry_count_not_negative"),
        CheckConstraint(
            "num_nonnulls(lease_owner, lease_expires_at)"
            " = CASE WHEN status = 'RUNNING' THEN 2 ELSE 0 END",
            name="lease_only_while_running",
        ),
        # For finding the jobs that are due.
        Index(
            "ix_reconciliation_jobs_next_attempt_at",
            "next_attempt_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"), index=True)
    # Unique: each attempt is investigated once, even if two workers notice it together.
    attempt_id: Mapped[UUID] = mapped_column(ForeignKey("payment_attempts.id"), unique=True)
    status: Mapped[str] = mapped_column(String(20), default=JobStatus.PENDING)
    # How many times we asked without getting an answer.
    retry_count: Mapped[int] = mapped_column(default=0)
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    last_error: Mapped[str | None] = mapped_column(String(64))
    # Which worker has it, and when to assume that the worker crashed.
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class OutboxEvent(Base):
    """A message waiting to be sent to RabbitMQ.

    It is saved together with the change it is about. Sending it directly could fail just after
    that change was saved, and then nobody would ever be told.
    """

    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("publish_attempts >= 0", name="publish_attempts_not_negative"),
        # For finding the messages that are not sent yet.
        Index(
            "ix_outbox_events_unpublished",
            "send_after",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    # What the message is about. For now, always a payment.
    aggregate_id: Mapped[UUID]
    event_type: Mapped[str] = mapped_column(String(64))
    # Only IDs. Whoever receives it reads the rest from Postgres, so it cannot be out of date.
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # Later than created_at if the work is not due yet.
    send_after: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    publish_attempts: Mapped[int] = mapped_column(default=0)
