from itertools import product

import pytest

from app.domain.attempt_state import (
    AttemptStatus,
    InvalidAttemptTransitionError,
    ensure_attempt_can_transition,
    is_attempt_final,
)

# Written out again on purpose: if someone edits the real table by mistake, this disagrees.
ALLOWED = {
    ("CREATED", "DISPATCHING"),
    ("CREATED", "FAILED_NO_CHARGE"),
    ("DISPATCHING", "SUCCEEDED"),
    ("DISPATCHING", "DECLINED"),
    ("DISPATCHING", "FAILED_NO_CHARGE"),
    ("DISPATCHING", "UNKNOWN"),
    ("UNKNOWN", "SUCCEEDED"),
    ("UNKNOWN", "DECLINED"),
    ("UNKNOWN", "FAILED_NO_CHARGE"),
}


@pytest.mark.parametrize(("current", "new"), list(product(AttemptStatus, repeat=2)))
def test_every_combination(current: AttemptStatus, new: AttemptStatus) -> None:
    if (current.value, new.value) in ALLOWED:
        ensure_attempt_can_transition(current, new)
    else:
        with pytest.raises(InvalidAttemptTransitionError, match=f"from {current} to {new}"):
            ensure_attempt_can_transition(current, new)


def test_final_statuses() -> None:
    assert {status for status in AttemptStatus if is_attempt_final(status)} == {
        AttemptStatus.SUCCEEDED,
        AttemptStatus.DECLINED,
        AttemptStatus.FAILED_NO_CHARGE,
    }
