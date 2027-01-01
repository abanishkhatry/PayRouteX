from itertools import product

import pytest

from app.domain.payment_state import (
    InvalidTransitionError,
    PaymentStatus,
    ensure_can_transition,
    is_final,
)

# Written out again on purpose: if someone edits the real table by mistake, this disagrees.
ALLOWED = {
    ("PENDING", "PROCESSING"),
    ("PENDING", "FAILED"),
    ("PROCESSING", "SUCCEEDED"),
    ("PROCESSING", "FAILED"),
    ("PROCESSING", "UNKNOWN"),
    ("PROCESSING", "PROCESSING"),
    ("UNKNOWN", "RECONCILING"),
    ("RECONCILING", "SUCCEEDED"),
    ("RECONCILING", "FAILED"),
    ("RECONCILING", "UNKNOWN"),
    ("RECONCILING", "PROCESSING"),
}


@pytest.mark.parametrize(("current", "new"), list(product(PaymentStatus, repeat=2)))
def test_every_combination(current: PaymentStatus, new: PaymentStatus) -> None:
    if (current.value, new.value) in ALLOWED:
        ensure_can_transition(current, new)
    else:
        with pytest.raises(InvalidTransitionError, match=f"from {current} to {new}"):
            ensure_can_transition(current, new)


def test_only_succeeded_and_failed_are_final() -> None:
    assert {status for status in PaymentStatus if is_final(status)} == {
        PaymentStatus.SUCCEEDED,
        PaymentStatus.FAILED,
    }
