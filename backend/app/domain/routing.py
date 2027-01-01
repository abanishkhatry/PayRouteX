"""Decides which processor gets a payment, in two stages:
1. check_eligibility works out which processors can take it, and why the others cannot.
2. PaymentRouter chooses one of them, following a policy.

It uses only what the processors table says. Being eligible means we may ask a processor, not that
it is available or that the charge will succeed.
"""

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum


class RoutingPolicy(StrEnum):
    # Processors take turns.
    ROUND_ROBIN = "ROUND_ROBIN"
    # The smallest fee for this payment.
    LOWEST_COST = "LOWEST_COST"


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
    # What a payment costs the shop: a fixed part in cents, plus a percentage (2.90 means 2.9%).
    base_fee_minor: int
    percentage_fee: Decimal

    def fee_minor(self, amount_minor: int) -> Decimal:
        """In cents, not rounded, so that small differences still count."""
        return self.base_fee_minor + amount_minor * self.percentage_fee / 100


@dataclass(frozen=True)
class PaymentProfile:
    """What routing needs to know about a payment."""

    issuer_country: str
    network: str
    currency: str
    amount_minor: int


@dataclass(frozen=True)
class Eligibility:
    # Processor IDs, in the order they were given.
    eligible: tuple[str, ...]
    # Every reason for each excluded processor, not only the first.
    excluded: Mapping[str, tuple[ExclusionReason, ...]]


@dataclass(frozen=True)
class Route:
    """The choice, with everything needed to explain it."""

    policy: RoutingPolicy
    eligibility: Eligibility
    # None if no processor can take the payment.
    selected: str | None
    # What was compared for each eligible processor. None if the policy compares nothing.
    scores: Mapping[str, Mapping[str, float]] | None


class PaymentRouter:
    def __init__(self, policy: RoutingPolicy) -> None:
        self.policy = policy
        # How many turns each group of eligible processors has had. Each group has its own count:
        # with a shared one, US and Indian cards arriving alternately could keep hitting the same
        # processor. It is only in memory, because losing it makes the sharing slightly uneven
        # and nothing worse.
        self._turns: Counter[tuple[str, ...]] = Counter()

    def route(self, payment: PaymentProfile, processors: Sequence[ProcessorProfile]) -> Route:
        eligibility = check_eligibility(payment, processors)
        eligible = eligibility.eligible
        if not eligible:
            return Route(self.policy, eligibility, selected=None, scores=None)
        match self.policy:
            case RoutingPolicy.ROUND_ROBIN:
                selected = eligible[self._turns[eligible] % len(eligible)]
                self._turns[eligible] += 1
                return Route(self.policy, eligibility, selected, scores=None)
            case RoutingPolicy.LOWEST_COST:
                fees = {
                    processor.id: processor.fee_minor(payment.amount_minor)
                    for processor in processors
                    if processor.id in eligible
                }
                # If two cost the same, the first one wins.
                selected = min(eligible, key=lambda processor_id: fees[processor_id])
                scores = {
                    processor_id: {"fee_minor": float(fee)} for processor_id, fee in fees.items()
                }
                return Route(self.policy, eligibility, selected, scores)


def check_eligibility(
    payment: PaymentProfile, processors: Sequence[ProcessorProfile]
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
