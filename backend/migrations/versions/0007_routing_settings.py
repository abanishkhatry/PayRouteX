"""Create routing_settings, starting with round robin.

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-31 20:00:00.000000
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0007"
down_revision: str | None = "0006"
branch_labels: str | None = None
depends_on: str | None = None

WEIGHTS = {"success": 0.4, "approval": 0.2, "latency": 0.2, "cost": 0.1, "load": 0.1}


def upgrade() -> None:
    routing_settings = op.create_table(
        "routing_settings",
        sa.Column("id", sa.Integer(), autoincrement=False, nullable=False),
        sa.Column("policy", sa.String(length=32), nullable=False),
        *(sa.Column(f"{name}_weight", sa.Double(), nullable=False) for name in WEIGHTS),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("id = 1", name=op.f("ck_routing_settings_only_one_row")),
        sa.CheckConstraint(
            "policy IN ('ROUND_ROBIN', 'LOWEST_COST', 'LOWEST_LATENCY', 'WEIGHTED')",
            name=op.f("ck_routing_settings_policy_known"),
        ),
        *(
            sa.CheckConstraint(
                f"{name}_weight BETWEEN 0 AND 1",
                name=op.f(f"ck_routing_settings_{name}_weight_in_range"),
            )
            for name in WEIGHTS
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_routing_settings")),
    )
    op.bulk_insert(
        routing_settings,
        [
            {
                "id": 1,
                "policy": "ROUND_ROBIN",
                **{f"{name}_weight": weight for name, weight in WEIGHTS.items()},
            }
        ],
    )


def downgrade() -> None:
    op.drop_table("routing_settings")
