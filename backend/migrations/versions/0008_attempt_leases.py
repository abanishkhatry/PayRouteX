"""Add leases to payment_attempts: who is working on an attempt, and until when.

Revision ID: 0008
Revises: 0007
Create Date: 2027-01-01 20:00:00.000000
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.add_column("payment_attempts", sa.Column("lease_owner", sa.String(length=64), nullable=True))
    op.add_column(
        "payment_attempts",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    # Attempts that were interrupted before leases existed. They get one that runs out like any
    # other, so they are found too.
    op.execute(
        "UPDATE payment_attempts SET lease_owner = 'before-leases',"
        " lease_expires_at = started_at + interval '30 seconds' WHERE status = 'DISPATCHING'"
    )
    op.create_check_constraint(
        op.f("ck_payment_attempts_lease_only_while_dispatching"),
        "payment_attempts",
        "num_nonnulls(lease_owner, lease_expires_at)"
        " = CASE WHEN status = 'DISPATCHING' THEN 2 ELSE 0 END",
    )
    op.create_index(
        "ix_payment_attempts_lease_expires_at",
        "payment_attempts",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'DISPATCHING'"),
    )


def downgrade() -> None:
    op.drop_index("ix_payment_attempts_lease_expires_at", table_name="payment_attempts")
    op.drop_constraint(
        op.f("ck_payment_attempts_lease_only_while_dispatching"), "payment_attempts", type_="check"
    )
    op.drop_column("payment_attempts", "lease_expires_at")
    op.drop_column("payment_attempts", "lease_owner")
