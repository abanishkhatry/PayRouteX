"""Database tables as Python classes. Import every model here: Alembic only sees imported ones."""

from app.core.database import Base
from app.models.catalog import CardProfile, Product

__all__ = ["Base", "CardProfile", "Product"]
