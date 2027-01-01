"""Database tables as Python classes. Import every model here: Alembic only sees imported ones."""

from app.core.database import Base
from app.models.catalog import CardProfile, Product
from app.models.order import Order, OrderStatus
from app.models.payment import (
    IdempotencyRecord,
    Payment,
    PaymentAttempt,
    PaymentEvent,
    RoutingDecision,
)
from app.models.processor import Processor
from app.models.routing import RoutingSettings

__all__ = [
    "Base",
    "CardProfile",
    "IdempotencyRecord",
    "Order",
    "OrderStatus",
    "Payment",
    "PaymentAttempt",
    "PaymentEvent",
    "Processor",
    "Product",
    "RoutingDecision",
    "RoutingSettings",
]
