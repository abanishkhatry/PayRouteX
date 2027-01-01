"""Decides which processor gets a payment, in two stages:
1. check_eligibility works out which processors can take it, and why the others cannot.
2. PaymentRouter chooses one of them, following a policy.

Being eligible means we may ask a processor, not that the charge will succeed.
"""

import math
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any

# With fewer recent results than this, a processor cannot be judged fairly.
MIN_RESULTS = 5
# LOWEST_LATENCY avoids processors that do their job less often than this.
MIN_SUCCESS_RATE = 0.8
# Anything this slow or slower gets the worst latency score.
SLOWEST_LATENCY_MS = 1_000


class RoutingPolicy(StrEnum):
    # Processors take turns.
    ROUND_ROBIN = "ROUND_ROBIN"
    # The smallest fee for this payment.
    LOWEST_COST = "LOWEST_COST"
    # The shortest typical time lately, among the reliable ones.
    LOWEST_LATENCY = "LOWEST_LATENCY"
    # The best score for success, approval, latency, cost and load.
    WEIGHTED = "WEIGHTED"


class ExclusionReason(StrEnum):
    DISABLED = "DISABLED"
    COUNTRY_NOT_SUPPORTED = "COUNTRY_NOT_SUPPORTED"
    NETWORK_NOT_SUPPORTED = "NETWORK_NOT_SUPPORTED"
    CURRENCY_NOT_SUPPORTED = "CURRENCY_NOT_SUPPORTED"
    # The rest depend on the moment, not on the processors table.
    # It already refused this payment.
    ALREADY_TRIED = "ALREADY_TRIED"
    # It keeps failing, and no test place is free.
    CIRCUIT_OPEN = "CIRCUIT_OPEN"
    # It is working on as many payments as it can take.
    AT_CAPACITY = "AT_CAPACITY"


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
    # How many payments it can work on at once.
    max_concurrency: int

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
class ProcessorStats:
    """How a processor has been doing lately. Rates are from 0 to 1, and None means there is
    nothing to work it out from."""

    requests: int
    in_progress: int
    # How often the processor did its job, whatever the bank's answer was.
    success_rate: float | None
    timeout_rate: float | None
    # Of the requests where it did its job, how many the bank approved.
    approval_rate: float | None
    # Also only from those requests: failing to connect is quick, but it is not good.
    p50_latency_ms: int | None
    p95_latency_ms: int | None


@dataclass(frozen=True)
class RoutingWeights:
    """How much each thing matters in the WEIGHTED policy. A starting point, not a proven best."""

    success: float = 0.4
    approval: float = 0.2
    latency: float = 0.2
    cost: float = 0.1
    load: float = 0.1


@dataclass(frozen=True)
class RoutingRules:
    """How to choose, as an operator set it."""

    policy: RoutingPolicy
    weights: RoutingWeights = RoutingWeights()


class Fallback(StrEnum):
    """Why a policy that needs measurements chose in another way."""

    # Redis could not be reached, so the processors take turns.
    NO_METRICS = "NO_METRICS"
    # Some processor has too few recent results, so the one with the fewest gets the payment.
    NOT_ENOUGH_DATA = "NOT_ENOUGH_DATA"


@dataclass(frozen=True)
class Route:
    """The choice, with everything needed to explain it."""

    policy: RoutingPolicy
    eligibility: Eligibility
    # None if no processor can take the payment.
    selected: str | None
    # What was compared. None if the policy compares nothing.
    scores: dict[str, Any] | None


class PaymentRouter:
    def __init__(self) -> None:
        # How many turns each group of processors has had. Each group has its own count: with a
        # shared one, US and Indian cards arriving alternately could keep hitting the same
        # processor. It is only in memory, because losing it makes the sharing slightly uneven
        # and nothing worse.
        self._turns: Counter[tuple[str, ...]] = Counter()

    def route(
        self,
        rules: RoutingRules,
        payment: PaymentProfile,
        processors: Sequence[ProcessorProfile],
        stats: Mapping[str, ProcessorStats] | None = None,
        unavailable: Mapping[str, Sequence[ExclusionReason]] | None = None,
    ) -> Route:
        """The stats are None if unavailable. Ties go to the first processor."""
        eligibility = check_eligibility(payment, processors, unavailable)
        eligible = [processor for processor in processors if processor.id in eligibility.eligible]
        selected: str | None
        scores: dict[str, Any] | None
        if not eligible:
            selected, scores = None, None
        elif rules.policy is RoutingPolicy.ROUND_ROBIN:
            selected, scores = self._take_turns(eligibility.eligible), None
        elif rules.policy is RoutingPolicy.LOWEST_COST:
            selected, scores = _lowest_cost(payment, eligible)
        elif stats is None:
            selected = self._take_turns(eligibility.eligible)
            scores = {"fallback": Fallback.NO_METRICS}
        elif any(stats[processor.id].requests < MIN_RESULTS for processor in eligible):
            selected, scores = self._gather_data(eligible, stats)
        elif rules.policy is RoutingPolicy.LOWEST_LATENCY:
            selected, scores = _lowest_latency(eligible, stats)
        else:
            selected, scores = _weighted(payment, eligible, stats, rules.weights)
        return Route(rules.policy, eligibility, selected, scores)

    def _take_turns(self, processor_ids: tuple[str, ...]) -> str:
        selected = processor_ids[self._turns[processor_ids] % len(processor_ids)]
        self._turns[processor_ids] += 1
        return selected

    def _gather_data(
        self, eligible: Sequence[ProcessorProfile], stats: Mapping[str, ProcessorStats]
    ) -> tuple[str, dict[str, Any]]:
        counts = {
            processor.id: stats[processor.id].requests + stats[processor.id].in_progress
            for processor in eligible
        }
        fewest = min(counts.values())
        # Payments arriving together see the same counts, so those with the fewest take turns.
        selected = self._take_turns(tuple(id for id, count in counts.items() if count == fewest))
        return selected, {
            "fallback": Fallback.NOT_ENOUGH_DATA,
            "processors": {
                id: {
                    "recent_requests": stats[id].requests,
                    "in_progress": stats[id].in_progress,
                }
                for id in counts
            },
        }


def _lowest_cost(
    payment: PaymentProfile, eligible: Sequence[ProcessorProfile]
) -> tuple[str, dict[str, Any]]:
    fees = {processor.id: processor.fee_minor(payment.amount_minor) for processor in eligible}
    return min(fees, key=lambda id: fees[id]), {
        "processors": {id: {"fee_minor": float(fee)} for id, fee in fees.items()}
    }


def _lowest_latency(
    eligible: Sequence[ProcessorProfile], stats: Mapping[str, ProcessorStats]
) -> tuple[str, dict[str, Any]]:
    compared = {processor.id: stats[processor.id] for processor in eligible}

    def order(processor_id: str) -> tuple[bool, float]:
        stat = compared[processor_id]
        # Latency only comes from requests that worked, so a processor that just stopped would
        # still look fast. Unreliable ones come last, however fast they are.
        unreliable = (stat.success_rate or 0.0) < MIN_SUCCESS_RATE
        return unreliable, math.inf if stat.p50_latency_ms is None else stat.p50_latency_ms

    return min(compared, key=order), {
        "processors": {
            id: {"p50_latency_ms": stat.p50_latency_ms, "success_rate": stat.success_rate}
            for id, stat in compared.items()
        }
    }


def _weighted(
    payment: PaymentProfile,
    eligible: Sequence[ProcessorProfile],
    stats: Mapping[str, ProcessorStats],
    weights: RoutingWeights,
) -> tuple[str, dict[str, Any]]:
    """Score = success + approval - latency - cost - load, each from 0 to 1 times its weight."""
    fees = {processor.id: processor.fee_minor(payment.amount_minor) for processor in eligible}
    highest_fee = max(fees.values())
    scores: dict[str, float] = {}
    details: dict[str, Any] = {}
    for processor in eligible:
        stat = stats[processor.id]
        # If nothing worked lately, the approval rate and latency are unknown: assume the worst.
        success = stat.success_rate or 0.0
        approval = stat.approval_rate or 0.0
        latency = (
            1.0
            if stat.p50_latency_ms is None
            else min(stat.p50_latency_ms / SLOWEST_LATENCY_MS, 1.0)
        )
        cost = float(fees[processor.id] / highest_fee) if highest_fee else 0.0
        load = min(stat.in_progress / processor.max_concurrency, 1.0)
        scores[processor.id] = (
            weights.success * success
            + weights.approval * approval
            - weights.latency * latency
            - weights.cost * cost
            - weights.load * load
        )
        details[processor.id] = {
            "score": round(scores[processor.id], 4),
            "success": round(success, 4),
            "approval": round(approval, 4),
            "latency": round(latency, 4),
            "cost": round(cost, 4),
            "load": round(load, 4),
        }
    return max(scores, key=lambda id: scores[id]), {
        "weights": asdict(weights),
        "processors": details,
    }


def check_eligibility(
    payment: PaymentProfile,
    processors: Sequence[ProcessorProfile],
    unavailable: Mapping[str, Sequence[ExclusionReason]] | None = None,
) -> Eligibility:
    """The reasons in "unavailable" are added to those from the processors table."""
    eligible: list[str] = []
    excluded: dict[str, tuple[ExclusionReason, ...]] = {}
    for processor in processors:
        reasons = (
            *_reasons_to_exclude(payment, processor),
            *(unavailable or {}).get(processor.id, ()),
        )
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
