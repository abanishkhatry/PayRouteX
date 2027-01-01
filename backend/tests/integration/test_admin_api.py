from typing import Any
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import Engine, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.domain.routing import RoutingPolicy
from app.main import create_app
from tests.integration.helpers import ADMIN, set_routing_policy

pytestmark = pytest.mark.integration

POLICY = "/api/v1/admin/routing-policy"
WEIGHTS = {"success": 0.4, "approval": 0.2, "latency": 0.2, "cost": 0.1, "load": 0.1}


async def pay(client: AsyncClient) -> dict[str, Any]:
    """Pays with a US card. Returns the routing decision."""
    order = await client.post("/api/v1/orders", json={"product_id": "latte", "quantity": 1})
    payment = await client.post(
        "/api/v1/payments",
        json={"order_id": order.json()["id"], "card_profile_id": "US-01"},
        headers={"Idempotency-Key": f"key-{uuid4()}"},
    )
    decisions = await client.get(f"/api/v1/payments/{payment.json()['payment_id']}/routing")
    decision: dict[str, Any] = decisions.json()[0]
    return decision


@pytest.mark.parametrize("headers", [{}, {"X-Admin-Token": "wrong"}, {"X-Admin-Token": "é"}])
@pytest.mark.parametrize(
    ("method", "url"),
    [
        ("GET", POLICY),
        ("PUT", POLICY),
        ("GET", "/api/v1/admin/processors"),
        ("GET", "/api/v1/admin/processors/a/metrics"),
        ("GET", "/api/v1/admin/reconciliation"),
        ("POST", "/api/v1/admin/reconciliation/5b9a1b7e-0000-4000-8000-000000000000/retry"),
    ],
)
async def test_nothing_works_without_the_token(
    client: AsyncClient, method: str, url: str, headers: dict[str, str]
) -> None:
    encoded = [(name.encode(), value.encode()) for name, value in headers.items()]
    body = {"policy": "LOWEST_COST"} if method == "PUT" else None
    response = await client.request(method, url, headers=encoded, json=body)
    assert response.status_code == 401
    assert (await client.get(POLICY, headers=ADMIN)).json()["policy"] == "ROUND_ROBIN"


async def test_nobody_gets_in_if_no_token_is_set() -> None:
    app = create_app(get_settings().model_copy(update={"admin_token": None}))
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
    ):
        for headers in ({}, {"X-Admin-Token": ""}, {"X-Admin-Token": "None"}):
            assert (await client.get(POLICY, headers=headers)).status_code == 401


async def test_change_applies_to_the_next_payment(client: AsyncClient) -> None:
    first = await pay(client)
    assert (first["routing_policy"], first["selected_processor_id"]) == ("ROUND_ROBIN", "a")

    response = await client.put(POLICY, headers=ADMIN, json={"policy": "LOWEST_COST"})
    assert response.status_code == 200
    # The weights were left out, so they did not change.
    assert (response.json()["policy"], response.json()["weights"]) == ("LOWEST_COST", WEIGHTS)
    assert (await client.get(POLICY, headers=ADMIN)).json() == response.json()

    for _ in range(2):
        decision = await pay(client)
        assert decision["routing_policy"] == "LOWEST_COST"
        assert decision["selected_processor_id"] == "b"


async def test_new_weights_are_used(client: AsyncClient) -> None:
    only_approval = dict.fromkeys(WEIGHTS, 0.0) | {"approval": 1.0}
    response = await client.put(
        POLICY, headers=ADMIN, json={"policy": "WEIGHTED", "weights": only_approval}
    )
    assert response.json()["weights"] == only_approval
    decisions = [await pay(client) for _ in range(16)]
    assert decisions[-1]["scores"]["weights"] == only_approval


async def test_change_reaches_other_backends_and_survives_a_restart(client: AsyncClient) -> None:
    await client.put(POLICY, headers=ADMIN, json={"policy": "WEIGHTED"})
    other = create_app()
    async with (
        other.router.lifespan_context(other),
        AsyncClient(transport=ASGITransport(other), base_url="http://test") as other_client,
    ):
        assert (await other_client.get(POLICY, headers=ADMIN)).json()["policy"] == "WEIGHTED"


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"policy": "CHEAPEST"},
        {"policy": "WEIGHTED", "weights": WEIGHTS | {"cost": -0.1}},
        {"policy": "WEIGHTED", "weights": WEIGHTS | {"cost": 1.1}},
        {"policy": "WEIGHTED", "weights": {"cost": 0.5}},
        {"policy": "WEIGHTED", "weights": WEIGHTS | {"luck": 0.5}},
        {"policy": "WEIGHTED", "weights": dict.fromkeys(WEIGHTS, 0)},
        {"policy": "WEIGHTED", "speed": 1},
    ],
)
async def test_bad_changes_are_refused(client: AsyncClient, body: dict[str, Any]) -> None:
    before = (await client.get(POLICY, headers=ADMIN)).json()
    assert (await client.put(POLICY, headers=ADMIN, json=body)).status_code == 422
    assert (await client.get(POLICY, headers=ADMIN)).json() == before


async def test_processors(client: AsyncClient) -> None:
    processors = (await client.get("/api/v1/admin/processors", headers=ADMIN)).json()
    assert [processor["id"] for processor in processors] == ["a", "b", "c"]
    assert processors[0] == {
        "id": "a",
        "name": "Processor A",
        "enabled": True,
        "supported_countries": ["US", "GB", "DE"],
        "supported_networks": ["VISA", "MASTERCARD"],
        "supported_currencies": ["USD"],
        "base_fee_minor": 30,
        "percentage_fee": 2.9,
        "max_concurrency": 10,
    }


async def test_metrics(client: AsyncClient) -> None:
    url = "/api/v1/admin/processors/a/metrics"
    before = (await client.get(url, headers=ADMIN)).json()
    assert (before["requests"], before["success_rate"]) == (0, None)
    await pay(client)
    assert (await client.get(url, headers=ADMIN)).json() == {
        "circuit_breaker": "CLOSED",
        "requests": 1,
        "in_progress": 0,
        "success_rate": 1.0,
        "timeout_rate": 0.0,
        "approval_rate": 1.0,
        "p50_latency_ms": 12,
        "p95_latency_ms": 12,
    }
    unknown = await client.get("/api/v1/admin/processors/z/metrics", headers=ADMIN)
    assert unknown.status_code == 404


@pytest.mark.parametrize(
    ("statement", "constraint"),
    [
        ("UPDATE routing_settings SET policy = 'CHEAPEST'", "policy_known"),
        ("UPDATE routing_settings SET cost_weight = -1", "cost_weight_in_range"),
        ("UPDATE routing_settings SET cost_weight = 'NaN'", "cost_weight_in_range"),
        (
            "INSERT INTO routing_settings SELECT 2, policy, success_weight, approval_weight,"
            " latency_weight, cost_weight, load_weight FROM routing_settings",
            "only_one_row",
        ),
    ],
)
def test_postgres_refuses_bad_settings(session: Session, statement: str, constraint: str) -> None:
    with pytest.raises(IntegrityError, match=constraint):
        session.execute(text(statement))


def test_database_and_code_agree_on_the_policies(database_engine: Engine) -> None:
    for policy in RoutingPolicy:
        set_routing_policy(database_engine, policy)
