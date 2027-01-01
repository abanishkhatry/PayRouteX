from dataclasses import replace

import pytest

from app.domain.routing import (
    ExclusionReason,
    PaymentProfile,
    ProcessorProfile,
    check_eligibility,
)

NETWORKS = frozenset({"VISA", "MASTERCARD"})
USD = frozenset({"USD"})

# The same countries as the real processors.
A = ProcessorProfile("a", True, frozenset({"US", "GB", "DE"}), NETWORKS, USD)
B = ProcessorProfile("b", True, frozenset({"US", "GB", "DE", "IN", "JP"}), NETWORKS, USD)
C = ProcessorProfile("c", True, frozenset({"US", "GB", "DE", "IN", "JP", "NP"}), NETWORKS, USD)

US_VISA = PaymentProfile(issuer_country="US", network="VISA", currency="USD")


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
    useless = ProcessorProfile("a", False, nothing, nothing, nothing)
    result = check_eligibility(US_VISA, [useless])
    assert result.eligible == ()
    assert set(result.excluded["a"]) == set(ExclusionReason)


def test_no_processors() -> None:
    result = check_eligibility(US_VISA, [])
    assert (result.eligible, result.excluded) == ((), {})
