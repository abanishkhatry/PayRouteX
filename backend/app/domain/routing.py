"""Works out which processors can take a payment, and why the others cannot.

It uses only what each processor says it accepts. Being eligible means we may ask it, not that
the charge will succeed.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum


class ExclusionReason(StrEnum):
    DISABLED = "DISABLED"
    COUNTRY_NOT_SUPPORTED = "COUNTRY_NOT_SUPPORTED"
    NETWORK_NOT_SUPPORTED = "NETWORK_NOT_SUPPORTED"
    CURRENCY_NOT_SUPPORTED = "CURRENCY_NOT_SUPPORTED"


@dataclass(frozen=True)
class ProcessorProfile:
    """What routing needs to know about a processor."""

    id: str
    enabled: bool
    countries: frozenset[str]
    networks: frozenset[str]
    currencies: frozenset[str]


@dataclass(frozen=True)
class PaymentProfile:
    """What routing needs to know about a payment."""

    issuer_country: str
    network: str
    currency: str


@dataclass(frozen=True)
class Eligibility:
    # Processor IDs, in the order they were given.
    eligible: tuple[str, ...]
    # Every reason for each excluded processor, not only the first.
    excluded: Mapping[str, tuple[ExclusionReason, ...]]


def check_eligibility(
    payment: PaymentProfile, processors: Iterable[ProcessorProfile]
) -> Eligibility:
    eligible: list[str] = []
    excluded: dict[str, tuple[ExclusionReason, ...]] = {}
    for processor in processors:
        reasons = _reasons_to_exclude(payment, processor)
        if reasons:
            excluded[processor.id] = reasons
        else:
            eligible.append(processor.id)
    return Eligibility(eligible=tuple(eligible), excluded=excluded)


def _reasons_to_exclude(
    payment: PaymentProfile, processor: ProcessorProfile
) -> tuple[ExclusionReason, ...]:
    checks = (
        (processor.enabled, ExclusionReason.DISABLED),
        (
            payment.issuer_country in processor.countries,
            ExclusionReason.COUNTRY_NOT_SUPPORTED,
        ),
        (payment.network in processor.networks, ExclusionReason.NETWORK_NOT_SUPPORTED),
        (payment.currency in processor.currencies, ExclusionReason.CURRENCY_NOT_SUPPORTED),
    )
    return tuple(reason for passed, reason in checks if not passed)
