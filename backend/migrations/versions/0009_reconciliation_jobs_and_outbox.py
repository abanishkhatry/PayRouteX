"""Create reconciliation_jobs and outbox_events.

Payments that are already UNKNOWN get no job here. The search for missing jobs will find them.

Revision ID: 0009
Revises: 0008
Create Date: 2027-01-01 21:00:00.000000
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0009"
down_revision: str | None = "0008"
branch_labels: str | None = None
depends_on: str | None = None


def _time(name: str, *, optional: bool = False) -> sa.Column[sa.DateTime]:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        server_default=None if optional else sa.text("now()"),
        nullable=optional,
    )


def upgrade() -> None:
    op.create_table(
        "reconciliation_jobs",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_id", sa.Uuid(), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("retry_count", sa.Integer(), nullable=False),
        _time("next_attempt_at"),
        sa.Column("last_error", sa.String(length=64), nullable=True),
        sa.Column("lease_owner", sa.String(length=64), nullable=True),
        _time("lease_expires_at", optional=True),
        _time("created_at"),
        _time("updated_at"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'RUNNING', 'RESOLVED', 'MANUAL_REVIEW')",
            name=op.f("ck_reconciliation_jobs_status_known"),
        ),
        sa.CheckConstraint(
            "retry_count >= 0", name=op.f("ck_reconciliation_jobs_retry_count_not_negative")
        ),
        sa.CheckConstraint(
            "num_nonnulls(lease_owner, lease_expires_at)"
            " = CASE WHEN status = 'RUNNING' THEN 2 ELSE 0 END",
            name=op.f("ck_reconciliation_jobs_lease_only_while_running"),
        ),
        sa.ForeignKeyConstraint(
            ["payment_id"], ["payments.id"], name=op.f("fk_reconciliation_jobs_payment_id_payments")
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["payment_attempts.id"],
            name=op.f("fk_reconciliation_jobs_attempt_id_payment_attempts"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_reconciliation_jobs")),
        sa.UniqueConstraint("attempt_id", name=op.f("uq_reconciliation_jobs_attempt_id")),
    )
    op.create_index(
        op.f("ix_reconciliation_jobs_payment_id"), "reconciliation_jobs", ["payment_id"]
    )
    op.create_index(
        "ix_reconciliation_jobs_next_attempt_at",
        "reconciliation_jobs",
        ["next_attempt_at"],
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_table(
        "outbox_events",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        _time("created_at"),
        _time("published_at", optional=True),
        sa.Column("publish_attempts", sa.Integer(), nullable=False),
        sa.CheckConstraint(
            "publish_attempts >= 0", name=op.f("ck_outbox_events_publish_attempts_not_negative")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_outbox_events")),
    )
    op.create_index(
        "ix_outbox_events_unpublished",
        "outbox_events",
        ["created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_table("outbox_events")
    op.drop_table("reconciliation_jobs")
