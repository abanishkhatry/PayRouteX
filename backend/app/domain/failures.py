"""Decides what a failed attempt means for trying again.

Safety comes first: if the customer may have been charged, the reason does not matter and nobody
else may be asked.
"""

from enum import StrEnum

from app.processors.adapter import COULD_NOT_CONNECT, OVERLOADED, ChargeOutcome


class FailureCategory(StrEnum):
    # Surely not charged, and another processor may do better. The only group that may be retried.
    TRANSIENT = "TRANSIENT"
    # Surely not charged, but trying again would not help or is not wanted.
    PERMANENT = "PERMANENT"
    # The customer may have been charged, so trying again could charge them twice.
    AMBIGUOUS = "AMBIGUOUS"


# A list of what may be retried, not of what may not: a reason we have never seen is not retried
# until someone decides that it should be.
RETRYABLE_REASONS = frozenset({COULD_NOT_CONNECT, OVERLOADED, "TEMPORARILY_REFUSED"})


def categorize_failure(outcome: ChargeOutcome, reason: str | None) -> FailureCategory | None:
    """None if the charge was approved."""
    match outcome:
        case ChargeOutcome.APPROVED:
            return None
        case ChargeOutcome.DECLINED:
            return FailureCategory.PERMANENT
        case ChargeOutcome.NOT_CHARGED:
            if reason in RETRYABLE_REASONS:
                return FailureCategory.TRANSIENT
            return FailureCategory.PERMANENT
        case ChargeOutcome.UNKNOWN:
            return FailureCategory.AMBIGUOUS
