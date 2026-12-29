from typing import Any
from uuid import uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import Engine, select, text, update
from sqlalchemy.orm import Session

from app.models import Payment, PaymentAttempt, Processor
from app.processors.adapter import ChargeOutcome, ChargeResult
from tests.integration.helpers import PretendProcessors

pytestmark = pytest.mark.integration


async def order_latte(
    client: AsyncClient, card: str = "NP-01", quantity: int = 1
) -> dict[str, Any]:
    """Places an order. Returns what to send to pay for it."""
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": quantity})
    return {
        "json": {"order_id": order.json()["id"], "card_profile_id": card},
        "headers": {"Idempotency-Key": f"key-{uuid4()}"},
    }


async def details(client: AsyncClient, payment: dict[str, Any]) -> tuple[Any, Any, Any]:
    url = f"/api/v1/payments/{payment['payment_id']}"
    return (
        (await client.get(f"/api/v1/orders/{payment['order_id']}")).json(),
        (await client.get(f"{url}/attempts")).json(),
        (await client.get(f"{url}/events")).json(),
    )


@pytest.mark.parametrize(
    ("result", "payment_status", "attempt_status", "order_status", "code", "category"),
    [
        (
            ChargeResult(ChargeOutcome.APPROVED, 12, transaction_id="tx-1"),
            "SUCCEEDED",
            "SUCCEEDED",
            "PAID",
            None,
            None,
        ),
        (
            ChargeResult(ChargeOutcome.DECLINED, 12, transaction_id="tx-1"),
            "FAILED",
            "DECLINED",
            "PAYMENT_FAILED",
            "CARD_DECLINED",
            "PERMANENT",
        ),
        (
            ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="OVERLOADED"),
            "FAILED",
            "FAILED_NO_CHARGE",
            "PAYMENT_FAILED",
            "OVERLOADED",
            "TRANSIENT",
        ),
        (
            ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="PERMANENTLY_REFUSED"),
            "FAILED",
            "FAILED_NO_CHARGE",
            "PAYMENT_FAILED",
            "PERMANENTLY_REFUSED",
            "PERMANENT",
        ),
        (
            ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT"),
            "UNKNOWN",
            "UNKNOWN",
            "PENDING_PAYMENT",
            "TIMED_OUT",
            "AMBIGUOUS",
        ),
    ],
    ids=["approved", "declined", "overloaded", "refused", "unknown"],
)
async def test_each_result(
    client: AsyncClient,
    processors: PretendProcessors,
    result: ChargeResult,
    payment_status: str,
    attempt_status: str,
    order_status: str,
    code: str | None,
    category: str | None,
) -> None:
    processors.result = result
    request = await order_latte(client, quantity=2)
    response = await client.post("/api/v1/payments", **request)
    assert response.status_code == 201
    payment = response.json()
    is_final = payment_status != "UNKNOWN"
    assert payment["status"] == payment_status
    assert payment["failure_code"] == (code if payment_status == "FAILED" else None)
    assert (payment["completed_at"] is not None) == is_final

    order, attempts, events = await details(client, payment)
    assert order["status"] == order_status
    assert len(attempts) == 1
    attempt = attempts[0]
    assert (attempt["status"], attempt["processor_id"], attempt["latency_ms"]) == (
        attempt_status,
        "c",
        12,
    )
    assert attempt["processor_transaction_id"] == result.transaction_id
    assert (attempt["failure_code"], attempt["failure_category"]) == (code, category)
    assert (attempt["completed_at"] is not None) == is_final
    assert [event["new_state"] for event in events] == ["PENDING", "PROCESSING", payment_status]
    assert [event["attempt_id"] for event in events] == [None] + [attempt["attempt_id"]] * 2
    assert events[2]["metadata"].get("reason") == code

    # What we sent: our own price, and the attempt's ID as the key.
    (processor_id, charge) = processors.calls[0]
    assert processor_id == "c"
    assert charge.request_key == attempt["attempt_id"]
    assert (charge.amount_minor, charge.issuer_country) == (1000, "NP")

    # Paying again changes nothing and never calls the processor a second time.
    again = await client.post("/api/v1/payments", **request)
    assert (again.status_code, again.json()) == (200, payment)
    assert len(processors.calls) == 1


@pytest.mark.parametrize(
    ("card", "processor"),
    [
        ("US-01", "a"),
        ("UK-01", "a"),
        ("DE-01", "a"),
        ("IN-01", "b"),
        ("JP-01", "b"),
        ("NP-01", "c"),
    ],
)
async def test_first_processor_that_accepts_the_card(
    client: AsyncClient, processors: PretendProcessors, card: str, processor: str
) -> None:
    await client.post("/api/v1/payments", **await order_latte(client, card))
    assert [processor_id for processor_id, _ in processors.calls] == [processor]


async def test_no_processor_accepts_the_card(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    def set_enabled(enabled: bool) -> None:
        with Session(database_engine) as session:
            session.execute(update(Processor).where(Processor.id == "c").values(enabled=enabled))
            session.commit()

    request = await order_latte(client, "NP-01")
    set_enabled(False)
    try:
        payment = (await client.post("/api/v1/payments", **request)).json()
    finally:
        set_enabled(True)
    assert (payment["status"], payment["failure_code"]) == ("FAILED", "NO_ELIGIBLE_PROCESSOR")
    assert (payment["processor"], payment["attempt_count"]) == (None, 0)
    order, attempts, events = await details(client, payment)
    assert (order["status"], attempts) == ("PAYMENT_FAILED", [])
    assert [event["new_state"] for event in events] == ["PENDING", "FAILED"]
    assert processors.calls == []


async def test_intention_is_saved_and_no_transaction_is_open_during_the_call(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    seen: list[Any] = []

    async def look() -> None:
        with Session(database_engine) as other:
            attempt = other.scalars(
                select(PaymentAttempt).where(
                    PaymentAttempt.processor_request_key == processors.calls[0][1].request_key
                )
            ).one()
            payment = other.get(Payment, attempt.payment_id)
            assert payment is not None
            open_transactions = other.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                    " AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'"
                )
            )
            seen.append((payment.status, payment.version, attempt.status, open_transactions))

    processors.during_call = look
    await client.post("/api/v1/payments", **await order_latte(client))
    assert seen == [("PROCESSING", 2, "DISPATCHING", 0)]


async def test_crash_during_the_call_never_charges_again(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    async def crash() -> None:
        raise SystemError("power cut")

    processors.during_call = crash
    request = await order_latte(client)
    with pytest.raises(SystemError):
        await client.post("/api/v1/payments", **request)

    processors.during_call = None
    again = await client.post("/api/v1/payments", **request)
    assert (again.status_code, again.json()["status"]) == (200, "PROCESSING")
    _, attempts, _ = await details(client, again.json())
    assert [attempt["status"] for attempt in attempts] == ["DISPATCHING"]
    assert len(processors.calls) == 1


async def test_late_result_changes_nothing(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    """Someone else, such as a future recovery worker, updates the payment during the call."""

    async def someone_else() -> None:
        with Session(database_engine) as other:
            attempt = other.scalars(
                select(PaymentAttempt).where(
                    PaymentAttempt.processor_request_key == processors.calls[0][1].request_key
                )
            ).one()
            other.execute(
                update(Payment)
                .where(Payment.id == attempt.payment_id)
                .values(status="UNKNOWN", version=Payment.version + 1)
            )
            other.commit()

    processors.during_call = someone_else
    payment = (await client.post("/api/v1/payments", **await order_latte(client))).json()
    assert payment["status"] == "UNKNOWN"
    order, attempts, events = await details(client, payment)
    assert order["status"] == "PENDING_PAYMENT"
    assert attempts[0]["status"] == "DISPATCHING"
    assert [event["new_state"] for event in events] == ["PENDING", "PROCESSING"]


async def test_unknown_payment_has_no_attempts_page(client: AsyncClient) -> None:
    assert (await client.get(f"/api/v1/payments/{uuid4()}/attempts")).status_code == 404
