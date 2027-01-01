import pytest

from app.processors.adapter import ChargeOutcome, ChargeResult
from app.services.circuit_breaker import says_working


@pytest.mark.parametrize(
    ("outcome", "reason", "working"),
    [
        (ChargeOutcome.APPROVED, None, True),
        (ChargeOutcome.DECLINED, None, True),
        (ChargeOutcome.NOT_CHARGED, "PERMANENTLY_REFUSED", True),
        (ChargeOutcome.NOT_CHARGED, "OVERLOADED", None),
        (ChargeOutcome.NOT_CHARGED, "TEMPORARILY_REFUSED", False),
        (ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT", False),
        (ChargeOutcome.UNKNOWN, "TIMED_OUT", False),
        (ChargeOutcome.UNKNOWN, "CONNECTION_LOST", False),
        (ChargeOutcome.UNKNOWN, "UNCLEAR_REPLY", False),
    ],
)
def test_what_a_result_says(
    outcome: ChargeOutcome, reason: str | None, working: bool | None
) -> None:
    assert says_working(ChargeResult(outcome, 12, reason=reason)) is working
