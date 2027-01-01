from collections import Counter
from dataclasses import replace
from decimal import Decimal

import pytest

from app.domain.routing import (
    ExclusionReason,
    PaymentProfile,
    PaymentRouter,
    ProcessorProfile,
    RoutingPolicy,
    check_eligibility,
)

NETWORKS = frozenset({"VISA", "MASTERCARD"})
USD = frozenset({"USD"})

# The same countries and fees as the real processors.
A = ProcessorProfile("a", True, frozenset({"US", "GB", "DE"}), NETWORKS, USD, 30, Decimal("2.90"))
B = ProcessorProfile(
    "b", True, frozenset({"US", "GB", "DE", "IN", "JP"}), NETWORKS, USD, 10, Decimal("1.90")
)
C = ProcessorProfile(
    "c", True, frozenset({"US", "GB", "DE", "IN", "JP", "NP"}), NETWORKS, USD, 20, Decimal("2.40")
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
    useless = ProcessorProfile("a", False, nothing, nothing, nothing, 0, Decimal(0))
    result = check_eligibility(US_VISA, [useless])
    assert result.eligible == ()
    assert set(result.excluded["a"]) == set(ExclusionReason)


def test_no_processors() -> None:
    result = check_eligibility(US_VISA, [])
    assert (result.eligible, result.excluded) == ((), {})


def choices(policy: RoutingPolicy, *payments: PaymentProfile) -> list[str | None]:
    router = PaymentRouter(policy)
    return [router.route(payment, PROCESSORS).selected for payment in payments]


def test_round_robin_takes_turns() -> None:
    chosen = choices(RoutingPolicy.ROUND_ROBIN, *[US_VISA] * 7)
    assert chosen == ["a", "b", "c", "a", "b", "c", "a"]


def test_round_robin_shares_fairly_when_cards_are_mixed() -> None:
    """With one shared count, every Indian card here would go to the same processor."""
    chosen = choices(RoutingPolicy.ROUND_ROBIN, *[US_VISA, INDIAN_VISA] * 6)
    assert Counter(chosen[0::2]) == {"a": 2, "b": 2, "c": 2}
    assert Counter(chosen[1::2]) == {"b": 3, "c": 3}


def test_round_robin_skips_a_disabled_processor() -> None:
    router = PaymentRouter(RoutingPolicy.ROUND_ROBIN)
    processors = [A, replace(B, enabled=False), C]
    assert [router.route(US_VISA, processors).selected for _ in range(4)] == ["a", "c", "a", "c"]


def test_lowest_cost() -> None:
    chosen = choices(RoutingPolicy.LOWEST_COST, US_VISA, INDIAN_VISA, NEPALI_VISA)
    assert chosen == ["b", "b", "c"]


def test_lowest_cost_depends_on_the_amount() -> None:
    """A fixed fee is better for large payments, and a percentage for small ones."""
    fixed = replace(A, base_fee_minor=50, percentage_fee=Decimal(0))
    percentage = replace(B, base_fee_minor=0, percentage_fee=Decimal(5))
    router = PaymentRouter(RoutingPolicy.LOWEST_COST)
    selected = [
        router.route(replace(US_VISA, amount_minor=amount), [fixed, percentage]).selected
        for amount in (999, 1000, 1001)
    ]
    # At exactly $10 both cost 50 cents, and the first one wins.
    assert selected == ["b", "a", "a"]


def test_lowest_cost_ignores_a_cheaper_processor_that_is_excluded() -> None:
    route = PaymentRouter(RoutingPolicy.LOWEST_COST).route(NEPALI_VISA, PROCESSORS)
    assert route.scores == {"c": {"fee_minor": 32.0}}


@pytest.mark.parametrize("policy", RoutingPolicy)
def test_no_policy_selects_anyone_when_nobody_is_eligible(policy: RoutingPolicy) -> None:
    route = PaymentRouter(policy).route(replace(US_VISA, issuer_country="FR"), PROCESSORS)
    assert (route.policy, route.selected, route.scores) == (policy, None, None)
    assert set(route.eligibility.excluded) == {"a", "b", "c"}
