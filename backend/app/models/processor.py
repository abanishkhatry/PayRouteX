from datetime import datetime
from decimal import Decimal

from sqlalchemy import ARRAY, CheckConstraint, DateTime, Numeric, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class Processor(Base):
    """A company we can ask to charge a card. Its network address is a setting, not a column,
    because it depends on where the backend runs."""

    __tablename__ = "processors"
    __table_args__ = (
        CheckConstraint("base_fee_minor >= 0", name="base_fee_not_negative"),
        CheckConstraint("percentage_fee BETWEEN 0 AND 100", name="percentage_fee_in_range"),
        CheckConstraint("max_concurrency > 0", name="max_concurrency_positive"),
        # Joined with commas, each list must look like "US,GB". An empty list is refused.
        CheckConstraint(
            "array_to_string(supported_countries, ',', '?') ~ '^[A-Z]{2}(,[A-Z]{2})*$'",
            name="supported_countries_codes",
        ),
        CheckConstraint(
            "array_to_string(supported_currencies, ',', '?') ~ '^[A-Z]{3}(,[A-Z]{3})*$'",
            name="supported_currencies_codes",
        ),
        CheckConstraint(
            "array_to_string(supported_networks, ',', '?')"
            " ~ '^(VISA|MASTERCARD)(,(VISA|MASTERCARD))*$'",
            name="supported_networks_known",
        ),
    )

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    name: Mapped[str] = mapped_column(String(100))
    enabled: Mapped[bool] = mapped_column(default=True)
    supported_countries: Mapped[list[str]] = mapped_column(ARRAY(String(2)))
    supported_networks: Mapped[list[str]] = mapped_column(ARRAY(String(20)))
    supported_currencies: Mapped[list[str]] = mapped_column(ARRAY(String(3)))
    # What a payment costs us: a fixed part in cents, plus a percentage (2.90 means 2.9%).
    base_fee_minor: Mapped[int]
    percentage_fee: Mapped[Decimal] = mapped_column(Numeric(5, 2))
    max_concurrency: Mapped[int]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
