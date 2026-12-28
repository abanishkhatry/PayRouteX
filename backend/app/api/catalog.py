"""Read-only lists the storefront needs: products and pretend cards."""

from collections.abc import Sequence

from fastapi import APIRouter
from sqlalchemy import select

from app.core.database import SessionDep
from app.models import CardProfile, Product
from app.schemas.catalog import CardProfileOut, ProductOut

router = APIRouter(prefix="/api/v1", tags=["catalog"])


@router.get("/products", response_model=list[ProductOut])
async def list_products(session: SessionDep) -> Sequence[Product]:
    """Everything the shop sells. Prices are in minor units: 500 means $5.00."""
    return (await session.scalars(select(Product).order_by(Product.id))).all()


@router.get("/card-profiles", response_model=list[CardProfileOut])
async def list_card_profiles(session: SessionDep) -> Sequence[CardProfile]:
    """The synthetic cards a customer can choose. None has a card number."""
    return (await session.scalars(select(CardProfile).order_by(CardProfile.id))).all()
