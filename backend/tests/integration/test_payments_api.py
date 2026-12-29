import asyncio
from typing import Any
from uuid import UUID, uuid4

import pytest
from httpx import AsyncClient, Response
from sqlalchemy import Engine, func, select, text
from sqlalchemy.exc import DataError
from sqlalchemy.orm import Session

from app.models import IdempotencyRecord, Payment, PaymentEvent
from app.services import payments

pytestmark = pytest.mark.integration


async def new_order(client: AsyncClient, quantity: int = 1) -> str:
    body = {"product_id": "latte", "quantity": quantity}
    order_id: str = (await client.post("/api/v1/orders", json=body)).json()["id"]
    return order_id


async def pay(client: AsyncClient, order_id: str, key: str, card: str = "NP-01") -> Response:
    return await client.post(
        "/api/v1/payments",
        json={"order_id": order_id, "card_profile_id": card},
        headers={"Idempotency-Key": key},
    )


def new_key() -> str:
    return f"key-{uuid4()}"


def count_rows(engine: Engine) -> tuple[int, ...]:
    with Session(engine) as session:
        return tuple(
            session.scalars(select(func.count()).select_from(table)).one()
            for table in (Payment, IdempotencyRecord, PaymentEvent)
        )


async def test_create_and_read_a_payment(client: AsyncClient) -> None:
    order_id = await new_order(client, quantity=2)
    response = await pay(client, order_id, new_key())
    assert response.status_code == 201
    payment = response.json()
    assert payment["order_id"] == order_id
    assert payment["card_profile_id"] == "NP-01"
    assert (payment["amount_minor"], payment["currency"]) == (1000, "USD")
    assert payment["status"] == "SUCCEEDED"
    assert (payment["processor"], payment["attempt_count"]) == ("Processor C", 1)
    assert payment["completed_at"] is not None

    saved = await client.get(response.headers["Location"])
    assert saved.status_code == 200
    assert saved.json() == payment

    events = (await client.get(f"/api/v1/payments/{payment['payment_id']}/events")).json()
    assert [(e["event_type"], e["previous_state"], e["new_state"]) for e in events] == [
        ("PAYMENT_CREATED", None, "PENDING"),
        ("STATUS_CHANGED", "PENDING", "PROCESSING"),
        ("STATUS_CHANGED", "PROCESSING", "SUCCEEDED"),
    ]
    assert events[0]["metadata"] == {}


async def test_repeating_a_request_returns_the_same_payment(
    client: AsyncClient, database_engine: Engine
) -> None:
    order_id, key = await new_order(client), new_key()
    first = await pay(client, order_id, key)
    before = count_rows(database_engine)
    second = await pay(client, order_id, key)
    assert (first.status_code, second.status_code) == (201, 200)
    assert second.json() == first.json()
    assert second.headers["Location"] == first.headers["Location"]
    assert count_rows(database_engine) == before


async def test_same_key_with_different_details_is_refused(
    client: AsyncClient, database_engine: Engine
) -> None:
    order_id, key = await new_order(client), new_key()
    await pay(client, order_id, key)
    other_order = await new_order(client)
    before = count_rows(database_engine)
    assert (await pay(client, order_id, key, card="US-01")).status_code == 409
    assert (await pay(client, other_order, key)).status_code == 409
    assert count_rows(database_engine) == before


async def test_new_key_for_an_order_with_a_payment_is_refused(
    client: AsyncClient, database_engine: Engine
) -> None:
    order_id = await new_order(client)
    first = (await pay(client, order_id, new_key())).json()
    before = count_rows(database_engine)
    response = await pay(client, order_id, new_key())
    assert response.status_code == 409
    assert response.json()["detail"]["payment_id"] == first["payment_id"]
    assert count_rows(database_engine) == before


async def test_unknown_ids(client: AsyncClient) -> None:
    assert (await pay(client, str(uuid4()), new_key())).status_code == 404
    order_id = await new_order(client)
    key = new_key()
    assert (await pay(client, order_id, key, card="XX-99")).status_code == 404
    # A refused request does not use up its key.
    assert (await pay(client, order_id, key)).status_code == 201
    assert (await client.get(f"/api/v1/payments/{uuid4()}")).status_code == 404
    assert (await client.get(f"/api/v1/payments/{uuid4()}/events")).status_code == 404


@pytest.mark.parametrize(
    ("headers", "extra"),
    [
        ({}, {}),
        ({"Idempotency-Key": ""}, {}),
        ({"Idempotency-Key": "k" * 256}, {}),
        ({"Idempotency-Key": "has space"}, {}),
        ({"Idempotency-Key": "ok"}, {"amount_minor": 1}),
    ],
)
async def test_invalid_requests_are_refused(
    client: AsyncClient, headers: dict[str, str], extra: dict[str, Any]
) -> None:
    body = {"order_id": await new_order(client), "card_profile_id": "NP-01", **extra}
    response = await client.post("/api/v1/payments", json=body, headers=headers)
    assert response.status_code == 422


async def test_all_or_nothing(
    client: AsyncClient, database_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If the event cannot be saved, the payment and the key are not saved either."""
    order_id, key = await new_order(client), new_key()
    before = count_rows(database_engine)
    monkeypatch.setattr(payments, "PAYMENT_CREATED", "x" * 65)
    with pytest.raises(DataError):
        await pay(client, order_id, key)
    assert count_rows(database_engine) == before
    monkeypatch.undo()
    assert (await pay(client, order_id, key)).status_code == 201


@pytest.mark.parametrize("same_key", [True, False])
async def test_losing_a_race(client: AsyncClient, database_engine: Engine, same_key: bool) -> None:
    """Holds the winner's transaction open, so the second request has passed its own check and is
    waiting in Postgres when the winner commits."""
    order_id, key = await new_order(client), new_key()
    with Session(database_engine) as winner:
        payment = Payment(
            order_id=UUID(order_id), card_profile_id="NP-01", amount_minor=500, currency="USD"
        )
        winner.add(payment)
        winner.flush()
        winner.add(
            IdempotencyRecord(
                merchant_id=payments.MERCHANT_ID,
                idempotency_key=key if same_key else new_key(),
                request_fingerprint=payments.fingerprint(UUID(order_id), "NP-01"),
                payment_id=payment.id,
            )
        )
        winner.flush()
        loser = asyncio.create_task(pay(client, order_id, key))
        await wait_until_blocked(database_engine)
        winner_id = str(payment.id)
        winner.commit()
    response = await loser
    if same_key:
        assert response.status_code == 200
        assert response.json()["payment_id"] == winner_id
        # The winner saved the payment but never charged it, so the repeat did.
        assert response.json()["status"] == "SUCCEEDED"
    else:
        assert response.status_code == 409
        assert response.json()["detail"]["payment_id"] == winner_id


async def wait_until_blocked(engine: Engine) -> None:
    query = text(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    async with asyncio.timeout(5):
        while True:
            with engine.connect() as connection:
                if connection.execute(query).scalar_one():
                    return
            await asyncio.sleep(0.02)
