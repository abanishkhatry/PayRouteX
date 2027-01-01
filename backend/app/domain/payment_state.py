"""The statuses a payment can have and the only changes allowed between them.

API requests and background workers must all use these rules. They cannot stop two workers
from changing the same payment at the same moment; the database does that.
"""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType


class PaymentStatus(StrEnum):
    # Saved, but no processor has been contacted.
    PENDING = "PENDING"
    # A processor is being tried now.
    PROCESSING = "PROCESSING"
    # The processor may have charged, but we never got a clear answer.
    UNKNOWN = "UNKNOWN"
    # We are asking the processor what really happened.
    RECONCILING = "RECONCILING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


# MappingProxyType makes the table read-only, so no other code can add a change to it.
ALLOWED_TRANSITIONS: Mapping[PaymentStatus, frozenset[PaymentStatus]] = MappingProxyType(
    {
        PaymentStatus.PENDING: frozenset(
            {
                PaymentStatus.PROCESSING,
                # No processor can take this card, so there is nobody to try.
                PaymentStatus.FAILED,
            }
        ),
        PaymentStatus.PROCESSING: frozenset(
            {
                PaymentStatus.SUCCEEDED,
                PaymentStatus.FAILED,
                PaymentStatus.UNKNOWN,
                # Moving to another processor, after the last one surely did not charge.
                PaymentStatus.PROCESSING,
            }
        ),
        # The only way out is to investigate. Trying again from here could charge twice.
        PaymentStatus.UNKNOWN: frozenset({PaymentStatus.RECONCILING}),
        PaymentStatus.RECONCILING: frozenset(
            {
                PaymentStatus.SUCCEEDED,
                PaymentStatus.FAILED,
                PaymentStatus.UNKNOWN,
                # Only once it is confirmed that the earlier try did not charge.
                PaymentStatus.PROCESSING,
            }
        ),
        PaymentStatus.SUCCEEDED: frozenset(),
        PaymentStatus.FAILED: frozenset(),
    }
)


class InvalidTransitionError(Exception):
    def __init__(self, current: PaymentStatus, new: PaymentStatus) -> None:
        super().__init__(f"A payment cannot change from {current} to {new}")
        self.current = current
        self.new = new


def ensure_can_transition(current: PaymentStatus, new: PaymentStatus) -> None:
    """Raise InvalidTransitionError unless this change is allowed."""
    if new not in ALLOWED_TRANSITIONS[current]:
        raise InvalidTransitionError(current, new)


def is_final(status: PaymentStatus) -> bool:
    """A final payment can never change again."""
    return not ALLOWED_TRANSITIONS[status]
