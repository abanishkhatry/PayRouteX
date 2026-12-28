from typing import Any
from uuid import uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import Engine, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import Order, Product

pytestmark = pytest.mark.integration


def count_orders(engine: Engine) -> int:
    with Session(engine) as session:
        return session.scalars(select(func.count()).select_from(Order)).one()


async def test_two_lattes_cost_ten_dollars(client: AsyncClient) -> None:
    response = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 2})
    assert response.status_code == 201
    order = response.json()
    assert order["product_id"] == "latte"
    assert order["quantity"] == 2
    assert order["amount_minor"] == 1000
    assert order["currency"] == "USD"
    assert order["status"] == "PENDING_PAYMENT"

    saved = await client.get(f"/api/v1/orders/{order['id']}")
    assert saved.status_code == 200
    assert saved.json() == order


@pytest.mark.parametrize(
    "body",
    [
        {"product_id": "latte", "quantity": 1, "amount_minor": 1},
        {"product_id": "latte", "quantity": 1, "price_minor": 1},
        {"product_id": "latte", "quantity": 0},
        {"product_id": "latte", "quantity": -1},
        {"product_id": "latte", "quantity": 11},
        {"product_id": "latte", "quantity": 1.5},
        {"product_id": "latte"},
        {"product_id": "bad\u0000id", "quantity": 1},
    ],
)
async def test_invalid_orders_are_refused_and_not_saved(
    client: AsyncClient, database_engine: Engine, body: dict[str, Any]
) -> None:
    before = count_orders(database_engine)
    assert (await client.post("/api/v1/orders", json=body)).status_code == 422
    assert count_orders(database_engine) == before


async def test_unknown_product_and_order(client: AsyncClient) -> None:
    response = await client.post("/api/v1/orders", json={"product_id": "tea", "quantity": 1})
    assert response.status_code == 404
    assert (await client.get(f"/api/v1/orders/{uuid4()}")).status_code == 404
    assert (await client.get("/api/v1/orders/not-a-uuid")).status_code == 422


async def test_price_change_does_not_alter_old_orders(
    client: AsyncClient, database_engine: Engine
) -> None:
    body = {"product_id": "latte", "quantity": 1}
    old = (await client.post("/api/v1/orders", json=body)).json()

    def set_price(price: int) -> None:
        with Session(database_engine) as session:
            session.execute(update(Product).values(price_minor=price))
            session.commit()

    set_price(600)
    try:
        new = (await client.post("/api/v1/orders", json=body)).json()
    finally:
        set_price(500)
    assert new["amount_minor"] == 600
    assert (await client.get(f"/api/v1/orders/{old['id']}")).json()["amount_minor"] == 500


@pytest.mark.parametrize(
    ("change", "constraint"),
    [
        ({"product_id": "tea"}, "fk_orders_product_id_products"),
        ({"quantity": 0}, "ck_orders_quantity_positive"),
        ({"amount_minor": 0}, "ck_orders_amount_positive"),
        ({"currency": "usd"}, "ck_orders_currency_code"),
        ({"status": "SHIPPED"}, "ck_orders_status_known"),
    ],
)
def test_postgres_refuses_bad_orders(
    database_engine: Engine, change: dict[str, Any], constraint: str
) -> None:
    good = {"product_id": "latte", "quantity": 1, "amount_minor": 500, "currency": "USD"}
    with Session(database_engine) as session:
        session.add(Order(**(good | change)))
        with pytest.raises(IntegrityError, match=constraint):
            session.flush()
