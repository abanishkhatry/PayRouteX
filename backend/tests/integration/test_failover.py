"""Trying another processor for the same payment: only when the last one surely did not charge."""

from typing import Any
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import AsyncClient
from sqlalchemy import Engine, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import Payment, PaymentAttempt
from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services import execution
from tests.integration.helpers import PretendProcessors

pytestmark = pytest.mark.integration

# With round robin, the first US payment of every test goes to A, and the next choice is B.
REFUSED = ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="OVERLOADED")
DECLINED = ChargeResult(ChargeOutcome.DECLINED, 12, transaction_id="tx-1")
TIMED_OUT = ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="TIMED_OUT")


async def new_request(client: AsyncClient, card: str = "US-01") -> dict[str, Any]:
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    return {
        "json": {"order_id": order.json()["id"], "card_profile_id": card},
        "headers": {"Idempotency-Key": f"key-{uuid4()}"},
    }


async def pay(client: AsyncClient, card: str = "US-01") -> dict[str, Any]:
    response = await client.post("/api/v1/payments", **await new_request(client, card))
    payment: dict[str, Any] = response.json()
    return payment


async def rows(client: AsyncClient, payment: dict[str, Any], page: str) -> list[dict[str, Any]]:
    response = await client.get(f"/api/v1/payments/{payment['payment_id']}/{page}")
    found: list[dict[str, Any]] = response.json()
    return found


def asked(processors: PretendProcessors) -> list[str]:
    return [processor_id for processor_id, _ in processors.calls]


@pytest.mark.parametrize("reason", ["OVERLOADED", "TEMPORARILY_REFUSED", "COULD_NOT_CONNECT"])
async def test_another_processor_takes_over(
    client: AsyncClient, processors: PretendProcessors, reason: str
) -> None:
    processors.results["a"] = ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason=reason)
    payment = await pay(client)
    assert (payment["status"], payment["processor"]) == ("SUCCEEDED", "Processor B")
    assert (payment["attempt_count"], payment["failure_code"]) == (2, None)
    order = await client.get(f"/api/v1/orders/{payment['order_id']}")
    assert order.json()["status"] == "PAID"

    first, second = await rows(client, payment, "attempts")
    assert (first["attempt_number"], first["processor_id"]) == (1, "a")
    assert (first["status"], first["failure_code"]) == ("FAILED_NO_CHARGE", reason)
    assert (second["attempt_number"], second["processor_id"]) == (2, "b")
    assert (second["status"], second["failure_code"]) == ("SUCCEEDED", None)

    decisions = await rows(client, payment, "routing")
    assert [decision["selected_processor_id"] for decision in decisions] == ["a", "b"]
    assert decisions[1]["excluded_processors"] == {"a": ["ALREADY_TRIED"]}

    events = await rows(client, payment, "events")
    assert [(event["event_type"], event["new_state"]) for event in events] == [
        ("PAYMENT_CREATED", "PENDING"),
        ("STATUS_CHANGED", "PROCESSING"),
        ("PROCESSOR_CHANGED", "PROCESSING"),
        ("STATUS_CHANGED", "SUCCEEDED"),
    ]
    assert events[2]["attempt_id"] == second["attempt_id"]
    assert events[2]["metadata"] == {
        "processor_id": "b",
        "attempt_number": 2,
        "previous_processor_id": "a",
        "reason": reason,
    }

    # The same payment, under a new key each time.
    (_, charge_a), (_, charge_b) = processors.calls
    assert [charge_a.request_key, charge_b.request_key] == [
        first["attempt_id"],
        second["attempt_id"],
    ]
    assert charge_a.amount_minor == charge_b.amount_minor == 500


@pytest.mark.parametrize(
    ("result", "status"),
    [
        (TIMED_OUT, "UNKNOWN"),
        (ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="CONNECTION_LOST"), "UNKNOWN"),
        (ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="UNCLEAR_REPLY"), "UNKNOWN"),
        # Even with a reason that is safe in another case.
        (ChargeResult(ChargeOutcome.UNKNOWN, 12, reason="OVERLOADED"), "UNKNOWN"),
        (DECLINED, "FAILED"),
        (ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="PERMANENTLY_REFUSED"), "FAILED"),
        (ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="SOMETHING_NEW"), "FAILED"),
    ],
)
async def test_nobody_else_is_asked(
    client: AsyncClient, processors: PretendProcessors, result: ChargeResult, status: str
) -> None:
    processors.result = result
    request = await new_request(client)
    payment = (await client.post("/api/v1/payments", **request)).json()
    assert (payment["status"], payment["attempt_count"]) == (status, 1)
    assert (await client.post("/api/v1/payments", **request)).json() == payment
    assert asked(processors) == ["a"]


@pytest.mark.parametrize(
    ("second", "status", "code"),
    [(TIMED_OUT, "UNKNOWN", None), (DECLINED, "FAILED", "CARD_DECLINED")],
)
async def test_second_processor_ends_it(
    client: AsyncClient,
    processors: PretendProcessors,
    second: ChargeResult,
    status: str,
    code: str | None,
) -> None:
    processors.results = {"a": REFUSED, "b": second}
    payment = await pay(client)
    assert (payment["status"], payment["failure_code"]) == (status, code)
    assert asked(processors) == ["a", "b"]


async def test_every_processor_refuses(client: AsyncClient, processors: PretendProcessors) -> None:
    processors.result = REFUSED
    processors.results["c"] = ChargeResult(
        ChargeOutcome.NOT_CHARGED, 12, reason="COULD_NOT_CONNECT"
    )
    payment = await pay(client)
    assert (payment["status"], payment["attempt_count"]) == ("FAILED", 3)
    assert payment["failure_code"] == "COULD_NOT_CONNECT"
    assert asked(processors) == ["a", "b", "c"] or asked(processors) == ["a", "c", "b"]
    order = await client.get(f"/api/v1/orders/{payment['order_id']}")
    assert order.json()["status"] == "PAYMENT_FAILED"


async def test_nobody_else_accepts_the_card(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    processors.result = REFUSED
    payment = await pay(client, "NP-01")
    assert (payment["status"], payment["failure_code"]) == ("FAILED", "OVERLOADED")
    assert asked(processors) == ["c"]
    _, last = await rows(client, payment, "routing")
    assert last["selected_processor_id"] is None
    assert last["excluded_processors"] == {
        "a": ["COUNTRY_NOT_SUPPORTED"],
        "b": ["COUNTRY_NOT_SUPPORTED"],
        "c": ["ALREADY_TRIED"],
    }


async def test_limit_on_attempts(
    app: FastAPI, client: AsyncClient, processors: PretendProcessors
) -> None:
    app.state.settings = app.state.settings.model_copy(update={"max_payment_attempts": 2})
    processors.result = REFUSED
    payment = await pay(client)
    assert (payment["status"], payment["attempt_count"]) == ("FAILED", 2)
    assert asked(processors) == ["a", "b"]


async def test_everything_is_saved_before_the_second_call(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine
) -> None:
    seen: list[Any] = []

    async def look() -> None:
        if len(processors.calls) < 2:
            return
        with Session(database_engine) as other:
            key = processors.calls[1][1].request_key
            second = other.scalars(
                select(PaymentAttempt).where(PaymentAttempt.processor_request_key == key)
            ).one()
            statuses = other.scalars(
                select(PaymentAttempt.status)
                .where(PaymentAttempt.payment_id == second.payment_id)
                .order_by(PaymentAttempt.attempt_number)
            ).all()
            payment = other.get_one(Payment, second.payment_id)
            open_transactions = other.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                    " AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'"
                )
            )
            seen.append((statuses, payment.status, payment.selected_processor_id))
            seen.append((payment.version, open_transactions))

    processors.results["a"] = REFUSED
    processors.during_call = look
    await pay(client)
    assert seen == [(["FAILED_NO_CHARGE", "DISPATCHING"], "PROCESSING", "b"), (3, 0)]


async def test_crash_during_the_second_call(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    async def crash() -> None:
        if len(processors.calls) == 2:
            raise SystemError("power cut")

    processors.results["a"] = REFUSED
    processors.during_call = crash
    request = await new_request(client)
    with pytest.raises(SystemError):
        await client.post("/api/v1/payments", **request)
    again = (await client.post("/api/v1/payments", **request)).json()
    assert (again["status"], again["attempt_count"]) == ("PROCESSING", 2)
    assert asked(processors) == ["a", "b"]


@pytest.mark.parametrize("what", ["payment", "attempt"])
async def test_late_refusal_does_not_cause_failover(
    client: AsyncClient, processors: PretendProcessors, database_engine: Engine, what: str
) -> None:
    """Someone else, such as a future recovery worker, takes over during the first call."""

    async def someone_else() -> None:
        key = processors.calls[0][1].request_key
        attempt = PaymentAttempt.processor_request_key == key
        with Session(database_engine) as other:
            if what == "attempt":
                other.execute(
                    update(PaymentAttempt)
                    .where(attempt)
                    .values(status="UNKNOWN", lease_owner=None, lease_expires_at=None)
                )
            else:
                payment_id = other.scalars(select(PaymentAttempt.payment_id).where(attempt)).one()
                other.execute(
                    update(Payment)
                    .where(Payment.id == payment_id)
                    .values(status="UNKNOWN", version=Payment.version + 1)
                )
            other.commit()

    processors.results["a"] = REFUSED
    processors.during_call = someone_else
    payment = await pay(client)
    assert payment["attempt_count"] == 1
    assert asked(processors) == ["a"]


async def test_postgres_stops_an_unsafe_failover(
    client: AsyncClient, processors: PretendProcessors, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pretends our rule is broken and allows a second try after a timeout."""
    monkeypatch.setattr(execution, "_may_try_another", lambda result: True)
    processors.result = TIMED_OUT
    request = await new_request(client)
    with pytest.raises(IntegrityError, match="one_that_may_charge"):
        await client.post("/api/v1/payments", **request)
    assert asked(processors) == ["a"]
