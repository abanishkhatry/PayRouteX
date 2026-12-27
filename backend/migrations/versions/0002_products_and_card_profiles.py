"""Create products and card_profiles, and add their starting rows.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-27 16:18:48.423349
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    card_profiles = op.create_table(
        "card_profiles",
        sa.Column("id", sa.String(length=32), nullable=False),
        sa.Column("issuer_country", sa.String(length=2), nullable=False),
        sa.Column("network", sa.String(length=20), nullable=False),
        sa.CheckConstraint(
            "issuer_country ~ '^[A-Z]{2}$'", name=op.f("ck_card_profiles_issuer_country_code")
        ),
        sa.CheckConstraint(
            "network IN ('VISA', 'MASTERCARD')", name=op.f("ck_card_profiles_network_known")
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_card_profiles")),
    )
    products = op.create_table(
        "products",
        sa.Column("id", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=100), nullable=False),
        sa.Column("price_minor", sa.Integer(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=False),
        sa.CheckConstraint("currency ~ '^[A-Z]{3}$'", name=op.f("ck_products_currency_code")),
        sa.CheckConstraint("price_minor > 0", name=op.f("ck_products_price_positive")),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_products")),
    )
    op.bulk_insert(
        products,
        [{"id": "latte", "name": "Latte", "price_minor": 500, "currency": "USD"}],
    )
    op.bulk_insert(
        card_profiles,
        [
            {"id": "US-01", "issuer_country": "US", "network": "VISA"},
            {"id": "NP-01", "issuer_country": "NP", "network": "VISA"},
            {"id": "UK-01", "issuer_country": "GB", "network": "MASTERCARD"},
            {"id": "IN-01", "issuer_country": "IN", "network": "VISA"},
            {"id": "JP-01", "issuer_country": "JP", "network": "MASTERCARD"},
            {"id": "DE-01", "issuer_country": "DE", "network": "VISA"},
        ],
    )


def downgrade() -> None:
    op.drop_table("products")
    op.drop_table("card_profiles")
