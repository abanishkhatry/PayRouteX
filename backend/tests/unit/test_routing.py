from collections import Counter
from dataclasses import replace
from decimal import Decimal
from typing import Any

import pytest

from app.domain.routing import (
    ExclusionReason,
    PaymentProfile,
    PaymentRouter,
    ProcessorProfile,
    ProcessorStats,
    RoutingPolicy,
    RoutingRules,
    RoutingWeights,
    check_eligibility,
)

NETWORKS = frozenset({"VISA", "MASTERCARD"})
USD = frozenset({"USD"})

# The same countries and fees as the real processors.
A = ProcessorProfile(
    "a", True, frozenset({"US", "GB", "DE"}), NETWORKS, USD, 30, Decimal("2.90"), 10
)
B = ProcessorProfile(
    "b", True, frozenset({"US", "GB", "DE", "IN", "JP"}), NETWORKS, USD, 10, Decimal("1.90"), 25
)
C = ProcessorProfile(
    "c",
    True,
    frozenset({"US", "GB", "DE", "IN", "JP", "NP"}),
    NETWORKS,
    USD,
    20,
    Decimal("2.40"),
    15,
)

US_VISA = PaymentProfile(issuer_country="US", network="VISA", currency="USD", amount_minor=500)
INDIAN_VISA = replace(US_VISA, issuer_country="IN")
NEPALI_VISA = replace(US_VISA, issuer_country="NP")
PROCESSORS = [A, B, C]


@pytest.mark.parametrize(
    ("country", "eligible"),
    [
        ("US", ("a", "b", "c")),
        ("GB", ("a", "b", "c")),
        ("DE", ("a", "b", "c")),
        ("IN", ("b", "c")),
        ("JP", ("b", "c")),
        ("NP", ("c",)),
        ("FR", ()),
    ],
)
def test_countries(country: str, eligible: tuple[str, ...]) -> None:
    result = check_eligibility(replace(US_VISA, issuer_country=country), [A, B, C])
    assert result.eligible == eligible
    # Everyone else is excluded, and we can say why.
    assert result.excluded == {
        processor.id: (ExclusionReason.COUNTRY_NOT_SUPPORTED,)
        for processor in (A, B, C)
        if processor.id not in eligible
    }


@pytest.mark.parametrize(
    ("processor", "reason"),
    [
        (replace(A, enabled=False), ExclusionReason.DISABLED),
        (replace(A, countries=frozenset({"NP"})), ExclusionReason.COUNTRY_NOT_SUPPORTED),
        (replace(A, networks=frozenset({"MASTERCARD"})), ExclusionReason.NETWORK_NOT_SUPPORTED),
        (replace(A, currencies=frozenset({"EUR"})), ExclusionReason.CURRENCY_NOT_SUPPORTED),
    ],
)
def test_each_reason(processor: ProcessorProfile, reason: ExclusionReason) -> None:
    result = check_eligibility(US_VISA, [processor, B])
    assert result.eligible == ("b",)
    assert result.excluded == {"a": (reason,)}


def test_every_reason_is_given_not_only_the_first() -> None:
    nothing = frozenset[str]()
    useless = ProcessorProfile("a", False, nothing, nothing, nothing, 0, Decimal(0), 1)
    result = check_eligibility(
        US_VISA,
        [useless],
        {
            "a": [
                ExclusionReason.ALREADY_TRIED,
                ExclusionReason.CIRCUIT_OPEN,
                ExclusionReason.AT_CAPACITY,
            ]
        },
    )
    assert result.eligible == ()
    assert set(result.excluded["a"]) == set(ExclusionReason)


@pytest.mark.parametrize("policy", RoutingPolicy)
def test_an_unavailable_processor_is_never_selected(policy: RoutingPolicy) -> None:
    router = PaymentRouter()
    unavailable: dict[str, list[ExclusionReason]] = {}
    for reason in (
        ExclusionReason.ALREADY_TRIED,
        ExclusionReason.CIRCUIT_OPEN,
        ExclusionReason.AT_CAPACITY,
    ):
        route = router.route(RoutingRules(policy), US_VISA, PROCESSORS, STATS, unavailable)
        assert route.selected is not None
        assert route.selected not in unavailable
        unavailable[route.selected] = [reason]
    last = router.route(RoutingRules(policy), US_VISA, PROCESSORS, STATS, unavailable)
    assert last.selected is None
    assert last.eligibility.excluded == {id: tuple(why) for id, why in unavailable.items()}


def test_no_processors() -> None:
    result = check_eligibility(US_VISA, [])
    assert (result.eligible, result.excluded) == ((), {})


def choices(policy: RoutingPolicy, *payments: PaymentProfile) -> list[str | None]:
    router = PaymentRouter()
    rules = RoutingRules(policy)
    return [router.route(rules, payment, PROCESSORS).selected for payment in payments]


def test_round_robin_takes_turns() -> None:
    chosen = choices(RoutingPolicy.ROUND_ROBIN, *[US_VISA] * 7)
    assert chosen == ["a", "b", "c", "a", "b", "c", "a"]


def test_round_robin_shares_fairly_when_cards_are_mixed() -> None:
    """With one shared count, every Indian card here would go to the same processor."""
    chosen = choices(RoutingPolicy.ROUND_ROBIN, *[US_VISA, INDIAN_VISA] * 6)
    assert Counter(chosen[0::2]) == {"a": 2, "b": 2, "c": 2}
    assert Counter(chosen[1::2]) == {"b": 3, "c": 3}


def test_round_robin_skips_a_disabled_processor() -> None:
    router = PaymentRouter()
    rules = RoutingRules(RoutingPolicy.ROUND_ROBIN)
    processors = [A, replace(B, enabled=False), C]
    assert [router.route(rules, US_VISA, processors).selected for _ in range(4)] == [
        "a",
        "c",
        "a",
        "c",
    ]


def test_lowest_cost() -> None:
    chosen = choices(RoutingPolicy.LOWEST_COST, US_VISA, INDIAN_VISA, NEPALI_VISA)
    assert chosen == ["b", "b", "c"]


def test_lowest_cost_depends_on_the_amount() -> None:
    """A fixed fee is better for large payments, and a percentage for small ones."""
    fixed = replace(A, base_fee_minor=50, percentage_fee=Decimal(0))
    percentage = replace(B, base_fee_minor=0, percentage_fee=Decimal(5))
    router = PaymentRouter()
    rules = RoutingRules(RoutingPolicy.LOWEST_COST)
    selected = [
        router.route(rules, replace(US_VISA, amount_minor=amount), [fixed, percentage]).selected
        for amount in (999, 1000, 1001)
    ]
    # At exactly $10 both cost 50 cents, and the first one wins.
    assert selected == ["b", "a", "a"]


def test_lowest_cost_ignores_a_cheaper_processor_that_is_excluded() -> None:
    route = PaymentRouter().route(RoutingRules(RoutingPolicy.LOWEST_COST), NEPALI_VISA, PROCESSORS)
    assert route.scores == {"processors": {"c": {"fee_minor": 32.0}}}


@pytest.mark.parametrize("policy", RoutingPolicy)
def test_no_policy_selects_anyone_when_nobody_is_eligible(policy: RoutingPolicy) -> None:
    route = PaymentRouter().route(
        RoutingRules(policy), replace(US_VISA, issuer_country="FR"), PROCESSORS
    )
    assert (route.policy, route.selected, route.scores) == (policy, None, None)
    assert set(route.eligibility.excluded) == {"a", "b", "c"}


def healthy(latency_ms: int | None = 100, **changes: Any) -> ProcessorStats:
    values: dict[str, Any] = {
        "requests": 20,
        "in_progress": 0,
        "success_rate": 1.0,
        "timeout_rate": 0.0,
        "approval_rate": 0.9,
        "p50_latency_ms": latency_ms,
        "p95_latency_ms": latency_ms,
        **changes,
    }
    return ProcessorStats(**values)


# Nothing it was asked lately worked.
BROKEN = healthy(None, success_rate=0.0, approval_rate=None)
STATS = {"a": healthy(115), "b": healthy(214), "c": healthy(337)}


def choose(
    policy: RoutingPolicy, stats: dict[str, ProcessorStats] | None, **options: Any
) -> tuple[str | None, dict[str, Any]]:
    route = PaymentRouter().route(RoutingRules(policy, **options), US_VISA, PROCESSORS, stats)
    assert route.scores is not None
    return route.selected, route.scores


def test_lowest_latency() -> None:
    selected, scores = choose(RoutingPolicy.LOWEST_LATENCY, STATS)
    assert selected == "a"
    assert scores["processors"]["b"] == {"p50_latency_ms": 214, "success_rate": 1.0}


def test_lowest_latency_puts_a_broken_processor_last() -> None:
    assert choose(RoutingPolicy.LOWEST_LATENCY, STATS | {"a": BROKEN})[0] == "b"


@pytest.mark.parametrize(("success_rate", "selected"), [(0.8, "a"), (0.79, "b")])
def test_lowest_latency_avoids_an_unreliable_processor(success_rate: float, selected: str) -> None:
    """A is still the fastest when it works."""
    stats = STATS | {"a": healthy(115, success_rate=success_rate)}
    assert choose(RoutingPolicy.LOWEST_LATENCY, stats)[0] == selected


def test_lowest_latency_when_all_are_unreliable() -> None:
    stats = {id: replace(stat, success_rate=0.5) for id, stat in STATS.items()}
    assert choose(RoutingPolicy.LOWEST_LATENCY, stats)[0] == "a"


def test_weighted_scores() -> None:
    selected, scores = choose(RoutingPolicy.WEIGHTED, STATS)
    assert selected == "b"
    assert {id: values["score"] for id, values in scores["processors"].items()} == {
        "a": 0.457,
        "b": 0.4934,
        "c": 0.4407,
    }
    assert scores["processors"]["a"] == {
        "score": 0.457,
        "success": 1.0,
        "approval": 0.9,
        "latency": 0.115,
        "cost": 1.0,
        "load": 0.0,
    }


@pytest.mark.parametrize(
    "worse_b",
    [
        healthy(214, success_rate=0.5),
        healthy(214, approval_rate=0.5),
        healthy(900),
        healthy(214, in_progress=25),
        BROKEN,
    ],
    ids=["failing", "declining", "slow", "busy", "broken"],
)
def test_weighted_moves_away_from_b(worse_b: ProcessorStats) -> None:
    assert choose(RoutingPolicy.WEIGHTED, STATS | {"b": worse_b})[0] == "a"


def test_weights_change_the_choice() -> None:
    only_latency = RoutingWeights(success=0, approval=0, latency=1, cost=0, load=0)
    selected, scores = choose(RoutingPolicy.WEIGHTED, STATS, weights=only_latency)
    assert selected == "a"
    assert scores["weights"]["latency"] == 1


@pytest.mark.parametrize("policy", [RoutingPolicy.LOWEST_LATENCY, RoutingPolicy.WEIGHTED])
def test_processor_with_the_fewest_results_goes_first_until_all_have_enough(
    policy: RoutingPolicy,
) -> None:
    few = STATS | {"c": healthy(337, requests=3, in_progress=1)}
    selected, scores = choose(policy, few)
    assert (selected, scores["fallback"]) == ("c", "NOT_ENOUGH_DATA")
    assert scores["processors"]["c"] == {"recent_requests": 3, "in_progress": 1}
    # A processor that cannot take the payment does not matter.
    route = PaymentRouter().route(
        RoutingRules(policy), INDIAN_VISA, PROCESSORS, STATS | {"a": healthy(requests=0)}
    )
    assert route.scores is not None and "fallback" not in route.scores


@pytest.mark.parametrize("policy", [RoutingPolicy.LOWEST_LATENCY, RoutingPolicy.WEIGHTED])
def test_processors_take_turns_without_stats(policy: RoutingPolicy) -> None:
    router = PaymentRouter()
    rules = RoutingRules(policy)
    routes = [router.route(rules, US_VISA, PROCESSORS, None) for _ in range(4)]
    assert [route.selected for route in routes] == ["a", "b", "c", "a"]
    assert routes[0].scores == {"fallback": "NO_METRICS"}
