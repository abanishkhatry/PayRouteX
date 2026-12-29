"""Create processors, with A, B and C, and payment_attempts.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-28 21:04:22.719579
"""

from decimal import Decimal

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0005"
down_revision: str | None = "0004"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    processors = op.create_table(
        "processors",
        sa.Column("id", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=100), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("supported_countries", sa.ARRAY(sa.String(length=2)), nullable=False),
        sa.Column("supported_networks", sa.ARRAY(sa.String(length=20)), nullable=False),
        sa.Column("supported_currencies", sa.ARRAY(sa.String(length=3)), nullable=False),
        sa.Column("base_fee_minor", sa.Integer(), nullable=False),
        sa.Column("percentage_fee", sa.Numeric(precision=5, scale=2), nullable=False),
        sa.Column("max_concurrency", sa.Integer(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "array_to_string(supported_countries, ',', '?') ~ '^[A-Z]{2}(,[A-Z]{2})*$'",
            name=op.f("ck_processors_supported_countries_codes"),
        ),
        sa.CheckConstraint(
            "array_to_string(supported_currencies, ',', '?') ~ '^[A-Z]{3}(,[A-Z]{3})*$'",
            name=op.f("ck_processors_supported_currencies_codes"),
        ),
        sa.CheckConstraint(
            "array_to_string(supported_networks, ',', '?')"
            " ~ '^(VISA|MASTERCARD)(,(VISA|MASTERCARD))*$'",
            name=op.f("ck_processors_supported_networks_known"),
        ),
        sa.CheckConstraint("base_fee_minor >= 0", name=op.f("ck_processors_base_fee_not_negative")),
        sa.CheckConstraint(
            "max_concurrency > 0", name=op.f("ck_processors_max_concurrency_positive")
        ),
        sa.CheckConstraint(
            "percentage_fee BETWEEN 0 AND 100", name=op.f("ck_processors_percentage_fee_in_range")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_processors")),
    )
    op.create_table(
        "payment_attempts",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("processor_id", sa.String(length=32), nullable=False),
        sa.Column("processor_request_key", sa.String(length=64), nullable=False),
        sa.Column("processor_transaction_id", sa.String(length=64), nullable=True),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("failure_code", sa.String(length=64), nullable=True),
        sa.Column("failure_category", sa.String(length=32), nullable=True),
        sa.Column("latency_ms", sa.Integer(), nullable=True),
        sa.Column(
            "response_metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "(status IN ('SUCCEEDED', 'DECLINED', 'FAILED_NO_CHARGE'))"
            " = (completed_at IS NOT NULL)",
            name=op.f("ck_payment_attempts_completed_at_matches_status"),
        ),
        sa.CheckConstraint(
            "status IN ('CREATED', 'DISPATCHING', 'UNKNOWN', 'SUCCEEDED', 'DECLINED',"
            " 'FAILED_NO_CHARGE')",
            name=op.f("ck_payment_attempts_status_known"),
        ),
        sa.CheckConstraint(
            "attempt_number > 0", name=op.f("ck_payment_attempts_attempt_number_positive")
        ),
        sa.CheckConstraint(
            "latency_ms >= 0", name=op.f("ck_payment_attempts_latency_not_negative")
        ),
        sa.ForeignKeyConstraint(
            ["payment_id"], ["payments.id"], name=op.f("fk_payment_attempts_payment_id_payments")
        ),
        sa.ForeignKeyConstraint(
            ["processor_id"],
            ["processors.id"],
            name=op.f("fk_payment_attempts_processor_id_processors"),
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_payment_attempts")),
        sa.UniqueConstraint(
            "payment_id",
            "attempt_number",
            name=op.f("uq_payment_attempts_payment_id_attempt_number"),
        ),
        sa.UniqueConstraint(
            "processor_id",
            "processor_request_key",
            name=op.f("uq_payment_attempts_processor_id_processor_request_key"),
        ),
    )
    op.create_index(
        "uq_payment_attempts_one_that_may_charge",
        "payment_attempts",
        ["payment_id"],
        unique=True,
        postgresql_where=sa.text("status NOT IN ('DECLINED', 'FAILED_NO_CHARGE')"),
    )
    op.add_column("payment_events", sa.Column("attempt_id", sa.Uuid(), nullable=True))
    op.create_foreign_key(
        op.f("fk_payment_events_attempt_id_payment_attempts"),
        "payment_events",
        "payment_attempts",
        ["attempt_id"],
        ["id"],
    )
    op.add_column(
        "payments", sa.Column("selected_processor_id", sa.String(length=32), nullable=True)
    )
    op.create_foreign_key(
        op.f("fk_payments_selected_processor_id_processors"),
        "payments",
        "processors",
        ["selected_processor_id"],
        ["id"],
    )
    # Simulated values. Countries: A has the least coverage and C the most.
    op.bulk_insert(
        processors,
        [
            {
                "id": processor_id,
                "name": f"Processor {processor_id.upper()}",
                "enabled": True,
                "supported_countries": countries,
                "supported_networks": ["VISA", "MASTERCARD"],
                "supported_currencies": ["USD"],
                "base_fee_minor": base_fee_minor,
                "percentage_fee": Decimal(percentage_fee),
                "max_concurrency": max_concurrency,
            }
            for processor_id, countries, base_fee_minor, percentage_fee, max_concurrency in [
                ("a", ["US", "GB", "DE"], 30, "2.90", 10),
                ("b", ["US", "GB", "DE", "IN", "JP"], 10, "1.90", 25),
                ("c", ["US", "GB", "DE", "IN", "JP", "NP"], 20, "2.40", 15),
            ]
        ],
    )


def downgrade() -> None:
    op.drop_constraint(
        op.f("fk_payments_selected_processor_id_processors"), "payments", type_="foreignkey"
    )
    op.drop_column("payments", "selected_processor_id")
    op.drop_constraint(
        op.f("fk_payment_events_attempt_id_payment_attempts"), "payment_events", type_="foreignkey"
    )
    op.drop_column("payment_events", "attempt_id")
    op.drop_index(
        "uq_payment_attempts_one_that_may_charge",
        table_name="payment_attempts",
        postgresql_where=sa.text("status NOT IN ('DECLINED', 'FAILED_NO_CHARGE')"),
    )
    op.drop_table("payment_attempts")
    op.drop_table("processors")
