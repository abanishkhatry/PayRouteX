import pytest

from app.domain.failures import FailureCategory, categorize_failure
from app.processors.adapter import ChargeOutcome

REASONS = [
    "OVERLOADED",
    "TEMPORARILY_REFUSED",
    "COULD_NOT_CONNECT",
    "PERMANENTLY_REFUSED",
    "TIMED_OUT",
    "CONNECTION_LOST",
    "UNCLEAR_REPLY",
    "SOMETHING_NEW",
    "",
    None,
]


def test_only_these_results_may_be_retried() -> None:
    """Every outcome with every reason. Anything added to this list must be safe to retry."""
    retryable = {
        (outcome, reason)
        for outcome in ChargeOutcome
        for reason in REASONS
        if categorize_failure(outcome, reason) is FailureCategory.TRANSIENT
    }
    assert retryable == {
        (ChargeOutcome.NOT_CHARGED, "OVERLOADED"),
        (ChargeOutcome.NOT_CHARGED, "TEMPORARILY_REFUSED"),
        (ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT"),
    }


@pytest.mark.parametrize("reason", REASONS)
def test_unknown_outcome_is_ambiguous_whatever_the_reason(reason: str | None) -> None:
    assert categorize_failure(ChargeOutcome.UNKNOWN, reason) is FailureCategory.AMBIGUOUS


@pytest.mark.parametrize(
    ("outcome", "reason"),
    [
        (ChargeOutcome.DECLINED, None),
        (ChargeOutcome.NOT_CHARGED, "PERMANENTLY_REFUSED"),
        (ChargeOutcome.NOT_CHARGED, "SOMETHING_NEW"),
        (ChargeOutcome.NOT_CHARGED, None),
    ],
)
def test_permanent(outcome: ChargeOutcome, reason: str | None) -> None:
    assert categorize_failure(outcome, reason) is FailureCategory.PERMANENT


def test_approved_is_not_a_failure() -> None:
    assert categorize_failure(ChargeOutcome.APPROVED, None) is None
