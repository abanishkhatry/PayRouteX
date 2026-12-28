"""Database tables as Python classes. Import every model here: Alembic only sees imported ones."""

from app.core.database import Base
from app.models.catalog import CardProfile, Product
from app.models.order import Order, OrderStatus

__all__ = ["Base", "CardProfile", "Order", "OrderStatus", "Product"]
