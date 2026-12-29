"""The statuses of one attempt to charge through one processor, and the changes allowed.

A payment is the goal, and may need several attempts. Each attempt has its own status.
"""

from collections.abc import Mapping
from enum import StrEnum
from types import MappingProxyType


class AttemptStatus(StrEnum):
    # Saved, but nothing has been sent.
    CREATED = "CREATED"
    # About to be sent, or sent and waiting. After a crash here, the charge may have happened.
    DISPATCHING = "DISPATCHING"
    # The processor may have charged, but we never got a clear answer.
    UNKNOWN = "UNKNOWN"
    SUCCEEDED = "SUCCEEDED"
    # The card's bank said no.
    DECLINED = "DECLINED"
    # The processor confirmed that it did not charge and never will for this attempt.
    FAILED_NO_CHARGE = "FAILED_NO_CHARGE"


_RESULTS = frozenset(
    {AttemptStatus.SUCCEEDED, AttemptStatus.DECLINED, AttemptStatus.FAILED_NO_CHARGE}
)

ALLOWED_TRANSITIONS: Mapping[AttemptStatus, frozenset[AttemptStatus]] = MappingProxyType(
    {
        AttemptStatus.CREATED: frozenset(
            {
                AttemptStatus.DISPATCHING,
                # Given up before sending anything.
                AttemptStatus.FAILED_NO_CHARGE,
            }
        ),
        AttemptStatus.DISPATCHING: _RESULTS | {AttemptStatus.UNKNOWN},
        AttemptStatus.UNKNOWN: _RESULTS,
        AttemptStatus.SUCCEEDED: frozenset(),
        AttemptStatus.DECLINED: frozenset(),
        AttemptStatus.FAILED_NO_CHARGE: frozenset(),
    }
)


class InvalidAttemptTransitionError(Exception):
    def __init__(self, current: AttemptStatus, new: AttemptStatus) -> None:
        super().__init__(f"An attempt cannot change from {current} to {new}")
        self.current = current
        self.new = new


def ensure_attempt_can_transition(current: AttemptStatus, new: AttemptStatus) -> None:
    """Raise InvalidAttemptTransitionError unless this change is allowed."""
    if new not in ALLOWED_TRANSITIONS[current]:
        raise InvalidAttemptTransitionError(current, new)


def is_attempt_final(status: AttemptStatus) -> bool:
    """A final attempt can never change again."""
    return not ALLOWED_TRANSITIONS[status]
