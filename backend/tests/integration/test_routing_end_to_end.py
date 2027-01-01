"""The rule that completes Milestone 4: different cards produce routing decisions we can explain.

Every test works out each decision again from what was saved, and compares our database with the
processors' ledgers.
"""

import asyncio
from collections import Counter
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import Engine

from app.domain.routing import RoutingPolicy
from app.services.processor_metrics import ProcessorMetrics
from tests.integration.end_to_end import app_using, check_against_ledgers, new_request, pay
from tests.integration.helpers import ADMIN, set_routing_policy
from tests.integration.real_processor import RealProcessor, free_port, running

pytestmark = pytest.mark.integration

ROUND_ROBIN, LOWEST_COST = RoutingPolicy.ROUND_ROBIN, RoutingPolicy.LOWEST_COST
LOWEST_LATENCY, WEIGHTED = RoutingPolicy.LOWEST_LATENCY, RoutingPolicy.WEIGHTED

ELIGIBLE = {
    "US-01": ["a", "b", "c"],
    "UK-01": ["a", "b", "c"],
    "DE-01": ["a", "b", "c"],
    "IN-01": ["b", "c"],
    "JP-01": ["b", "c"],
    "NP-01": ["c"],
}


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, RealProcessor]]:
    """A is the fastest and B, as in the processors table, the cheapest."""
    folder = tmp_path_factory.mktemp("processors")
    processors = {
        "a": RealProcessor("a", folder, latency_ms=20, max_concurrency=100),
        "b": RealProcessor("b", folder, latency_ms=70, max_concurrency=100),
        "c": RealProcessor("c", folder, latency_ms=120, max_concurrency=100),
    }
    with running(*processors.values()):
        yield processors


@pytest.fixture
async def client(
    real: dict[str, RealProcessor], routing_policy: RoutingPolicy, database_engine: Engine
) -> AsyncIterator[AsyncClient]:
    set_routing_policy(database_engine, routing_policy)
    async with app_using(real.values(), timeout_seconds=2) as client:
        yield client


async def pay_together(client: AsyncClient, *cards: str) -> list[dict[str, Any]]:
    requests = [await new_request(client, card) for card in cards]
    responses = await asyncio.gather(*(pay(client, request) for request in requests))
    return [response.json() for response in responses]


async def explained(client: AsyncClient, payment: dict[str, Any]) -> dict[str, Any]:
    """The payment's first routing decision, after checking that what was saved explains every
    choice made for it."""
    url = f"/api/v1/payments/{payment['payment_id']}"
    decisions = (await client.get(f"{url}/routing")).json()
    attempts = (await client.get(f"{url}/attempts")).json()
    tried: list[str] = []
    for decision, attempt in zip(decisions, attempts, strict=True):
        selected, eligible = decision["selected_processor_id"], decision["eligible_processor_ids"]
        assert attempt["processor_id"] == selected, "the decision was not followed"
        accepting = ELIGIBLE[payment["card_profile_id"]]
        assert eligible == [id for id in accepting if id not in tried]
        assert decision["excluded_processors"] == {
            id: ["ALREADY_TRIED"] if id in tried else ["COUNTRY_NOT_SUPPORTED"]
            for id in "abc"
            if id not in eligible
        }
        assert selected in _best(decision["routing_policy"], eligible, decision["scores"])
        tried.append(selected)
    return dict(decisions[0])


def _best(policy: str, eligible: list[str], scores: dict[str, Any] | None) -> set[str]:
    """Who could have been selected, using only the saved scores."""
    if policy == ROUND_ROBIN:
        assert scores is None
        return set(eligible)
    assert scores is not None
    fallback = scores.get("fallback")
    if fallback == "NO_METRICS":
        return set(eligible)
    compared = scores["processors"]
    assert set(compared) == set(eligible)
    # The lowest rank is the best.
    ranks: dict[str, Any]
    if fallback == "NOT_ENOUGH_DATA":
        assert min(values["recent_requests"] for values in compared.values()) < 5
        ranks = {id: v["recent_requests"] + v["in_progress"] for id, v in compared.items()}
    elif policy == LOWEST_COST:
        ranks = {id: v["fee_minor"] for id, v in compared.items()}
    elif policy == LOWEST_LATENCY:
        ranks = {id: (v["success_rate"] < 0.8, v["p50_latency_ms"]) for id, v in compared.items()}
    else:
        for values in compared.values():
            weights = scores["weights"]
            expected = (
                weights["success"] * values["success"]
                + weights["approval"] * values["approval"]
                - weights["latency"] * values["latency"]
                - weights["cost"] * values["cost"]
                - weights["load"] * values["load"]
            )
            assert values["score"] == pytest.approx(expected, abs=0.001)
        ranks = {id: -v["score"] for id, v in compared.items()}
    best = min(ranks.values())
    return {id for id, rank in ranks.items() if rank == best}


@pytest.mark.parametrize(
    ("routing_policy", "final_round"),
    [
        # Counted over the whole batch below instead.
        (ROUND_ROBIN, None),
        (LOWEST_COST, ["b", "b", "b", "b", "b", "c"]),
        (LOWEST_LATENCY, ["a", "a", "a", "b", "b", "c"]),
        (WEIGHTED, ["b", "b", "b", "b", "b", "c"]),
    ],
)
async def test_same_batch_under_every_policy(
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    final_round: list[str] | None,
) -> None:
    rounds = [await pay_together(client, *ELIGIBLE) for _ in range(9)]
    payments = [payment for payments in rounds for payment in payments]
    assert {payment["status"] for payment in payments} == {"SUCCEEDED"}
    chosen = [
        [(await explained(client, payment))["selected_processor_id"] for payment in payments]
        for payments in rounds
    ]
    if final_round is None:
        # 27 payments shared by A, B and C, 18 by B and C, and 9 only for C.
        assert Counter(id for ids in chosen for id in ids) == {"a": 9, "b": 18, "c": 27}
    else:
        assert chosen[-1] == final_round
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in payments]
    )


@pytest.mark.parametrize(
    ("routing_policy", "stopped", "most", "least"),
    [
        (ROUND_ROBIN, "b", 4, 4),
        (LOWEST_COST, "b", 12, 12),
        (LOWEST_LATENCY, "a", 4, 1),
        (WEIGHTED, "b", 4, 1),
    ],
)
async def test_processor_stops_partway_through(
    client: AsyncClient,
    real: dict[str, RealProcessor],
    database_engine: Engine,
    stopped: str,
    most: int,
    least: int,
) -> None:
    """Every payment succeeds through another processor. Only the policies that look at the
    measurements stop choosing the stopped one first."""
    before = [payment for _ in range(6) for payment in await pay_together(client, *["US-01"] * 3)]
    real[stopped].stop()
    try:
        after = [(await pay_together(client, "US-01"))[0] for _ in range(12)]
    finally:
        real[stopped].start()
        real[stopped].wait_until_ready()
    chosen = [(await explained(client, payment))["selected_processor_id"] for payment in after]
    assert least <= chosen.count(stopped) <= most
    for payment, processor_id in zip(after, chosen, strict=True):
        assert payment["status"] == "SUCCEEDED"
        assert payment["attempt_count"] == (2 if processor_id == stopped else 1)
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in before + after]
    )


async def test_policy_changes_while_payments_are_running(
    client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine
) -> None:
    """explained() fails if a decision mixes two policies."""

    async def keep_changing() -> None:
        for policy in [*RoutingPolicy] * 5:
            response = await client.put(
                "/api/v1/admin/routing-policy", headers=ADMIN, json={"policy": policy}
            )
            assert response.status_code == 200
            await asyncio.sleep(0.02)

    async def keep_paying() -> list[dict[str, Any]]:
        return [payment for _ in range(5) for payment in await pay_together(client, "US-01")]

    _, *results = await asyncio.gather(keep_changing(), *(keep_paying() for _ in range(10)))
    payments = [payment for result in results for payment in result]
    assert {payment["status"] for payment in payments} == {"SUCCEEDED"}
    policies = {(await explained(client, payment))["routing_policy"] for payment in payments}
    assert len(policies) > 1
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in payments]
    )


@pytest.mark.parametrize("routing_policy", [LOWEST_LATENCY, WEIGHTED])
async def test_redis_is_unreachable(
    real: dict[str, RealProcessor], routing_policy: RoutingPolicy, database_engine: Engine
) -> None:
    set_routing_policy(database_engine, routing_policy)
    redis = Redis(host="127.0.0.1", port=free_port())
    async with app_using(real.values(), 2, ProcessorMetrics(redis)) as client:
        payments = await pay_together(client, *["US-01"] * 6)
        decisions = [await explained(client, payment) for payment in payments]
    await redis.aclose()
    assert {payment["status"] for payment in payments} == {"SUCCEEDED"}
    assert {decision["scores"]["fallback"] for decision in decisions} == {"NO_METRICS"}
    chosen = Counter(decision["selected_processor_id"] for decision in decisions)
    assert chosen == {"a": 2, "b": 2, "c": 2}
    check_against_ledgers(
        database_engine, real.values(), [payment["payment_id"] for payment in payments]
    )


@pytest.mark.parametrize("routing_policy", RoutingPolicy)
async def test_100_identical_requests_still_charge_once(
    client: AsyncClient, real: dict[str, RealProcessor], database_engine: Engine
) -> None:
    def charges() -> int:
        return sum(len(processor.ledger()) for processor in real.values())

    before = charges()
    request = await new_request(client)
    responses = await asyncio.gather(*(pay(client, request) for _ in range(100)))
    assert Counter(response.status_code for response in responses) == {201: 1, 200: 99}
    assert charges() == before + 1, "the card must be charged exactly once"
    payment = (await pay(client, request)).json()
    assert payment["status"] == "SUCCEEDED"
    await explained(client, payment)
    check_against_ledgers(database_engine, real.values(), [payment["payment_id"]])
