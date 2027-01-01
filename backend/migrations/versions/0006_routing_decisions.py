"""Create routing_decisions.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-31 12:00:00.000000
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0006"
down_revision: str | None = "0005"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "routing_decisions",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("routing_policy", sa.String(length=32), nullable=False),
        sa.Column("eligible_processor_ids", sa.ARRAY(sa.String(length=32)), nullable=False),
        sa.Column("excluded_processors", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("selected_processor_id", sa.String(length=32), nullable=True),
        sa.Column(
            "scores", postgresql.JSONB(none_as_null=True, astext_type=sa.Text()), nullable=True
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "selected_processor_id IS NULL OR selected_processor_id = ANY (eligible_processor_ids)",
            name=op.f("ck_routing_decisions_selected_is_eligible"),
        ),
        sa.CheckConstraint(
            "(selected_processor_id IS NULL) = (cardinality(eligible_processor_ids) = 0)",
            name=op.f("ck_routing_decisions_selected_if_any_eligible"),
        ),
        sa.ForeignKeyConstraint(
            ["payment_id"], ["payments.id"], name=op.f("fk_routing_decisions_payment_id_payments")
        ),
        sa.ForeignKeyConstraint(
            ["selected_processor_id"],
            ["processors.id"],
            name=op.f("fk_routing_decisions_selected_processor_id_processors"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_routing_decisions")),
    )
    op.create_index(
        op.f("ix_routing_decisions_payment_id"), "routing_decisions", ["payment_id"], unique=False
    )

    # Alembic does not draft triggers, so this one is written by hand, like the one in 0004.
    op.execute("""
        CREATE FUNCTION refuse_routing_decision_change() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'routing_decisions is append-only: % is not allowed', TG_OP
                USING ERRCODE = 'restrict_violation';
        END;
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER routing_decisions_append_only
        BEFORE UPDATE OR DELETE OR TRUNCATE ON routing_decisions
        FOR EACH STATEMENT EXECUTE FUNCTION refuse_routing_decision_change()
    """)


def downgrade() -> None:
    op.drop_index(op.f("ix_routing_decisions_payment_id"), table_name="routing_decisions")
    op.drop_table("routing_decisions")
    op.execute("DROP FUNCTION refuse_routing_decision_change()")
