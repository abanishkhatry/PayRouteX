import pytest

from app.processors.adapter import ChargeOutcome
from app.services.processor_metrics import RecentResult, summarize


def results(
    outcome: ChargeOutcome, *latencies: int, reason: str | None = None
) -> list[RecentResult]:
    return [RecentResult(0, outcome, reason, latency) for latency in latencies]


def test_no_results() -> None:
    stats = summarize([], in_progress=2)
    assert (stats.requests, stats.in_progress) == (0, 2)
    assert stats.success_rate is stats.timeout_rate is stats.approval_rate is None
    assert stats.p50_latency_ms is stats.p95_latency_ms is None


def test_declines_are_not_failures() -> None:
    stats = summarize(
        results(ChargeOutcome.APPROVED, 10) + results(ChargeOutcome.DECLINED, 10, 10, 10), 0
    )
    assert (stats.success_rate, stats.approval_rate) == (1, 0.25)


def test_failures_do_not_change_the_approval_rate_or_the_latency() -> None:
    stats = summarize(
        results(ChargeOutcome.APPROVED, 100, 100, 100)
        + results(ChargeOutcome.DECLINED, 100)
        + results(ChargeOutcome.NOT_CHARGED, 1, 1, reason="COULD_NOT_CONNECT")
        + results(ChargeOutcome.UNKNOWN, 3000, reason="TIMED_OUT")
        + results(ChargeOutcome.UNKNOWN, 5, reason="CONNECTION_LOST"),
        0,
    )
    assert stats.requests == 8
    assert (stats.success_rate, stats.timeout_rate, stats.approval_rate) == (0.5, 0.125, 0.75)
    assert (stats.p50_latency_ms, stats.p95_latency_ms) == (100, 100)


@pytest.mark.parametrize(
    ("latencies", "p50", "p95"),
    [
        ([7], 7, 7),
        ([30, 10, 20], 20, 30),
        (list(range(100, 0, -1)), 50, 95),
    ],
)
def test_percentiles(latencies: list[int], p50: int, p95: int) -> None:
    stats = summarize(results(ChargeOutcome.APPROVED, *latencies), 0)
    assert (stats.p50_latency_ms, stats.p95_latency_ms) == (p50, p95)
