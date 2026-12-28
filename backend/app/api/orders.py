from uuid import UUID

from fastapi import APIRouter, HTTPException, status

from app.core.database import SessionDep
from app.models import Order, Product
from app.schemas.order import OrderCreate, OrderOut

router = APIRouter(prefix="/api/v1/orders", tags=["orders"])


@router.post(
    "",
    response_model=OrderOut,
    status_code=status.HTTP_201_CREATED,
    responses={404: {"description": "Unknown product"}},
)
async def create_order(body: OrderCreate, session: SessionDep) -> Order:
    """Save an order. The total comes from our own price, never from the customer."""
    product = await session.get(Product, body.product_id)
    if product is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Product not found")

    order = Order(
        product_id=product.id,
        quantity=body.quantity,
        amount_minor=product.price_minor * body.quantity,
        currency=product.currency,
    )
    session.add(order)
    # Nothing is saved until this line succeeds.
    await session.commit()
    return order


@router.get(
    "/{order_id}",
    response_model=OrderOut,
    responses={404: {"description": "Unknown order"}},
)
async def get_order(order_id: UUID, session: SessionDep) -> Order:
    order = await session.get(Order, order_id)
    if order is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Order not found")
    return order
