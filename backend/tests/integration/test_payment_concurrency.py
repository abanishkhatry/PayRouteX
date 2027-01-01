"""The rule that completes Milestone 2: repeated requests produce one logical payment.

Each test sends many requests at the same moment, then checks both the answers and the rows
in Postgres.
"""

import asyncio
from collections import Counter
from collections.abc import Iterator
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient, Response
from sqlalchemy import Engine, func, select
from sqlalchemy.orm import Session

from app.models import (
    IdempotencyRecord,
    Payment,
    PaymentAttempt,
    PaymentEvent,
    Processor,
    RoutingDecision,
)

pytestmark = pytest.mark.integration

REQUESTS = 100


async def new_orders(client: AsyncClient, count: int) -> list[str]:
    body = {"product_id": "latte", "quantity": 1}
    responses = await asyncio.gather(
        *(client.post("/api/v1/orders", json=body) for _ in range(count))
    )
    return [response.json()["id"] for response in responses]


async def pay_all(client: AsyncClient, requests: list[tuple[str, str]]) -> list[Response]:
    """Send every (order ID, key) pair at the same moment."""
    return await asyncio.gather(
        *(
            client.post(
                "/api/v1/payments",
                json={"order_id": order_id, "card_profile_id": "NP-01"},
                headers={"Idempotency-Key": key},
            )
            for order_id, key in requests
        )
    )


def statuses(responses: list[Response]) -> Counter[int]:
    return Counter(response.status_code for response in responses)


def saved_payments(engine: Engine, order_ids: list[str]) -> set[str]:
    """The payments saved for these orders. Also checks that each was charged once."""
    with Session(engine) as session:
        ids = session.scalars(
            select(Payment.id).where(Payment.order_id.in_([UUID(order) for order in order_ids]))
        ).all()
        # The events are: created, processing, succeeded.
        for table, expected in (
            (IdempotencyRecord, 1),
            (RoutingDecision, 1),
            (PaymentAttempt, 1),
            (PaymentEvent, 3),
        ):
            rows = session.execute(
                select(table.payment_id, func.count())
                .where(table.payment_id.in_(ids))
                .group_by(table.payment_id)
            ).all()
            assert {payment_id: count for payment_id, count in rows} == dict.fromkeys(ids, expected)
    return {str(payment_id) for payment_id in ids}


async def test_identical_requests_create_one_payment(
    client: AsyncClient, database_engine: Engine
) -> None:
    orders = await new_orders(client, 1)
    responses = await pay_all(client, [(orders[0], f"same-{uuid4()}")] * REQUESTS)

    assert statuses(responses) == {201: 1, 200: REQUESTS - 1}
    saved = saved_payments(database_engine, orders)
    assert len(saved) == 1
    assert {response.json()["payment_id"] for response in responses} == saved


async def test_different_keys_for_one_order_create_one_payment(
    client: AsyncClient, database_engine: Engine
) -> None:
    orders = await new_orders(client, 1)
    responses = await pay_all(client, [(orders[0], f"key-{uuid4()}") for _ in range(REQUESTS)])

    assert statuses(responses) == {201: 1, 409: REQUESTS - 1}
    saved = saved_payments(database_engine, orders)
    assert len(saved) == 1
    # Every refusal names the payment that already exists.
    refused = [response.json()["detail"] for response in responses if response.status_code == 409]
    assert {detail["payment_id"] for detail in refused} == saved


async def test_one_key_for_many_orders_creates_one_payment(
    client: AsyncClient, database_engine: Engine
) -> None:
    orders = await new_orders(client, REQUESTS)
    key = f"shared-{uuid4()}"
    responses = await pay_all(client, [(order_id, key) for order_id in orders])

    assert statuses(responses) == {201: 1, 409: REQUESTS - 1}
    assert len(saved_payments(database_engine, orders)) == 1


@pytest.fixture
def room_for_all(database_engine: Engine) -> Iterator[None]:
    """C normally takes 15 payments at once, and routing turns away the rest."""
    with Session(database_engine) as session:
        processor = session.get_one(Processor, "c")
        usual, processor.max_concurrency = processor.max_concurrency, REQUESTS
        session.commit()
        yield
        processor.max_concurrency = usual
        session.commit()


@pytest.mark.usefixtures("room_for_all")
async def test_separate_orders_all_get_a_payment(
    client: AsyncClient, database_engine: Engine
) -> None:
    """Without this, code that refused everything would pass the tests above."""
    orders = await new_orders(client, REQUESTS)
    responses = await pay_all(client, [(order_id, f"key-{uuid4()}") for order_id in orders])

    assert statuses(responses) == {201: REQUESTS}
    assert [response.json()["order_id"] for response in responses] == orders
    assert len(saved_payments(database_engine, orders)) == REQUESTS
