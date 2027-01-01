import asyncio
from collections import Counter
from typing import Any
from uuid import uuid4

import pytest
from httpx import AsyncClient
from sqlalchemy import Engine, select, text, update
from sqlalchemy.orm import Session

from app.domain.routing import RoutingPolicy
from app.models import Payment, PaymentAttempt, Processor, RoutingDecision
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


async def routing(client: AsyncClient, payment: dict[str, Any]) -> list[dict[str, Any]]:
    response = await client.get(f"/api/v1/payments/{payment['payment_id']}/routing")
    decisions: list[dict[str, Any]] = response.json()
    return decisions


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
            ChargeResult(ChargeOutcome.NOT_CHARGED, 12, reason="SOMETHING_NEW"),
            "FAILED",
            "FAILED_NO_CHARGE",
            "PAYMENT_FAILED",
            "SOMETHING_NEW",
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
    ids=["approved", "declined", "overloaded", "refused", "new_reason", "unknown"],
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
    ("card", "eligible"),
    [
        ("US-01", ["a", "b", "c"]),
        ("UK-01", ["a", "b", "c"]),
        ("DE-01", ["a", "b", "c"]),
        ("IN-01", ["b", "c"]),
        ("JP-01", ["b", "c"]),
        ("NP-01", ["c"]),
    ],
)
async def test_decision_is_saved_and_followed(
    client: AsyncClient, processors: PretendProcessors, card: str, eligible: list[str]
) -> None:
    payment = (await client.post("/api/v1/payments", **await order_latte(client, card))).json()
    assert [processor_id for processor_id, _ in processors.calls] == [eligible[0]]

    (decision,) = await routing(client, payment)
    assert decision.pop("created_at")
    assert decision == {
        "routing_policy": "ROUND_ROBIN",
        "eligible_processor_ids": eligible,
        "excluded_processors": {
            processor: ["COUNTRY_NOT_SUPPORTED"]
            for processor in ("a", "b", "c")
            if processor not in eligible
        },
        "selected_processor_id": eligible[0],
        "scores": None,
    }


@pytest.mark.parametrize(
    ("routing_policy", "expected"),
    [
        (RoutingPolicy.ROUND_ROBIN, {"a": 10, "b": 10, "c": 10}),
        (RoutingPolicy.LOWEST_COST, {"b": 30}),
    ],
)
async def test_30_payments_at_once_follow_the_policy(
    client: AsyncClient,
    processors: PretendProcessors,
    routing_policy: RoutingPolicy,
    expected: dict[str, int],
) -> None:
    requests = [await order_latte(client, "US-01") for _ in range(30)]
    responses = await asyncio.gather(
        *(client.post("/api/v1/payments", **request) for request in requests)
    )
    assert Counter(processor_id for processor_id, _ in processors.calls) == expected
    for response in responses:
        (decision,) = await routing(client, response.json())
        assert decision["routing_policy"] == routing_policy
        assert response.json()["processor"][-1].lower() == decision["selected_processor_id"]


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_COST])
async def test_fees_are_saved_with_the_decision(client: AsyncClient) -> None:
    payment = (await client.post("/api/v1/payments", **await order_latte(client, "US-01"))).json()
    (decision,) = await routing(client, payment)
    # On $5.00: A charges 30 + 2.9%, B 10 + 1.9% and C 20 + 2.4%.
    assert decision["scores"] == {
        "processors": {
            "a": {"fee_minor": 44.5},
            "b": {"fee_minor": 19.5},
            "c": {"fee_minor": 32.0},
        }
    }


async def pay_in_turn(client: AsyncClient, count: int) -> list[dict[str, Any]]:
    """Pays for US orders one after another. Returns the routing decisions."""
    decisions = []
    for _ in range(count):
        payment = await client.post("/api/v1/payments", **await order_latte(client, "US-01"))
        decisions += await routing(client, payment.json())
    return decisions


def chosen(decisions: list[dict[str, Any]]) -> Counter[str]:
    return Counter(decision["selected_processor_id"] for decision in decisions)


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.WEIGHTED])
async def test_weighted_moves_away_from_a_failing_processor(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    learning = await pay_in_turn(client, 15)
    assert chosen(learning) == {"a": 5, "b": 5, "c": 5}
    assert {decision["scores"]["fallback"] for decision in learning} == {"NOT_ENOUGH_DATA"}

    # All equally good, so the cheapest wins.
    healthy = await pay_in_turn(client, 5)
    assert chosen(healthy) == {"b": 5}
    assert healthy[0]["scores"]["weights"] == {
        "success": 0.4,
        "approval": 0.2,
        "latency": 0.2,
        "cost": 0.1,
        "load": 0.1,
    }
    assert set(healthy[0]["scores"]["processors"]) == {"a", "b", "c"}

    processors.results["b"] = ChargeResult(ChargeOutcome.UNKNOWN, 3000, reason="TIMED_OUT")
    failing = await pay_in_turn(client, 10)
    assert chosen(failing)["b"] <= 2
    assert failing[-1]["selected_processor_id"] == "c"


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_LATENCY])
async def test_lowest_latency_moves_away_from_a_slow_processor(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    for processor_id, latency_ms in (("a", 100), ("b", 200), ("c", 300)):
        processors.results[processor_id] = ChargeResult(ChargeOutcome.APPROVED, latency_ms)
    await pay_in_turn(client, 15)
    assert chosen(await pay_in_turn(client, 3)) == {"a": 3}

    processors.results["a"] = ChargeResult(ChargeOutcome.APPROVED, 900)
    decisions = await pay_in_turn(client, 15)
    assert decisions[-1]["selected_processor_id"] == "b"
    assert decisions[-1]["scores"]["processors"]["a"]["p50_latency_ms"] == 900


@pytest.mark.parametrize("routing_policy", [RoutingPolicy.LOWEST_LATENCY, RoutingPolicy.WEIGHTED])
async def test_payments_arriving_together_without_data_are_shared_out(
    client: AsyncClient, processors: PretendProcessors
) -> None:
    requests = [await order_latte(client, "US-01") for _ in range(30)]
    await asyncio.gather(*(client.post("/api/v1/payments", **request) for request in requests))
    counts = Counter(processor_id for processor_id, _ in processors.calls)
    assert min(counts[processor_id] for processor_id in "abc") >= 5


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
    (decision,) = await routing(client, payment)
    assert (decision["selected_processor_id"], decision["eligible_processor_ids"]) == (None, [])
    assert decision["excluded_processors"] == {
        "a": ["COUNTRY_NOT_SUPPORTED"],
        "b": ["COUNTRY_NOT_SUPPORTED"],
        "c": ["DISABLED"],
    }


async def test_old_decisions_keep_the_old_reasons(
    client: AsyncClient, database_engine: Engine
) -> None:
    """A starts accepting Nepal later. What we decided before must not change."""

    def set_countries(countries: list[str]) -> None:
        with Session(database_engine) as session:
            session.execute(
                update(Processor).where(Processor.id == "a").values(supported_countries=countries)
            )
            session.commit()

    old = (await client.post("/api/v1/payments", **await order_latte(client))).json()
    before = await routing(client, old)
    set_countries(["US", "GB", "DE", "NP"])
    try:
        new = (await client.post("/api/v1/payments", **await order_latte(client))).json()
    finally:
        set_countries(["US", "GB", "DE"])
    assert await routing(client, old) == before
    assert before[0]["selected_processor_id"] == "c"
    assert (await routing(client, new))[0]["selected_processor_id"] == "a"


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
            selected = other.scalars(
                select(RoutingDecision.selected_processor_id).where(
                    RoutingDecision.payment_id == payment.id
                )
            ).all()
            open_transactions = other.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                    " AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'"
                )
            )
            seen.append(
                (payment.status, payment.version, attempt.status, selected, open_transactions)
            )

    processors.during_call = look
    await client.post("/api/v1/payments", **await order_latte(client))
    assert seen == [("PROCESSING", 2, "DISPATCHING", ["c"], 0)]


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


@pytest.mark.parametrize("page", ["attempts", "routing"])
async def test_unknown_payment_has_no_pages(client: AsyncClient, page: str) -> None:
    assert (await client.get(f"/api/v1/payments/{uuid4()}/{page}")).status_code == 404
