"""The shop's fixed lists: what it sells and the pretend cards customers can pay with.

Their rows are added by a migration. They use short readable IDs instead of UUIDs because
these are small lists we write ourselves.
"""

from sqlalchemy import CheckConstraint, String
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Product(Base):
    __tablename__ = "products"
    __table_args__ = (
        CheckConstraint("price_minor > 0", name="price_positive"),
        CheckConstraint("currency ~ '^[A-Z]{3}$'", name="currency_code"),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(100))
    # Whole cents, never a decimal: 500 means $5.00.
    price_minor: Mapped[int]
    currency: Mapped[str] = mapped_column(String(3))


class CardProfile(Base):
    """A pretend card. It has no card number, only what routing needs to know."""

    __tablename__ = "card_profiles"
    __table_args__ = (
        CheckConstraint("issuer_country ~ '^[A-Z]{2}$'", name="issuer_country_code"),
        CheckConstraint("network IN ('VISA', 'MASTERCARD')", name="network_known"),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    # Two-letter ISO code, so the United Kingdom is GB.
    issuer_country: Mapped[str] = mapped_column(String(2))
    network: Mapped[str] = mapped_column(String(20))
