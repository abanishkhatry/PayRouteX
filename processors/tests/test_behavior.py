from pathlib import Path

import pytest

from app.behavior import decide, latency_seconds
from app.config import Settings
from app.ledger import Outcome

KEYS = [f"attempt-{number}" for number in range(1000)]


def processor(processor_id: str) -> Settings:
    config = Path(__file__).parents[1] / "config" / f"{processor_id}.env"
    return Settings(_env_file=config)


@pytest.mark.parametrize(
    ("processor_id", "country", "rate"),
    [
        ("a", "US", 98),
        ("a", "NP", 88),
        ("b", "US", 92),
        ("b", "NP", 90),
        ("c", "US", 90),
        ("c", "NP", 96),
    ],
)
def test_approval_rates(processor_id: str, country: str, rate: int) -> None:
    settings = processor(processor_id)
    outcomes = [decide(settings, key, country) for key in KEYS]
    assert outcomes.count(Outcome.APPROVED) / 10 == pytest.approx(rate, abs=3)
    assert outcomes == [decide(settings, key, country) for key in KEYS]


@pytest.mark.parametrize(("processor_id", "usual_ms"), [("a", 80), ("b", 180), ("c", 300)])
def test_speed(processor_id: str, usual_ms: int) -> None:
    settings = processor(processor_id)
    times = [latency_seconds(settings, key, 0) * 1000 for key in KEYS]
    assert min(times) >= usual_ms * 0.79
    assert max(times) <= usual_ms * 1.21
    assert sum(times) / len(times) == pytest.approx(usual_ms, rel=0.03)


def test_slows_down_as_it_fills_up() -> None:
    settings = processor("a")
    times = [latency_seconds(settings, "attempt-1", others) for others in range(10)]
    assert times == sorted(times)
    assert times[-1] == pytest.approx(times[0] * 1.9)
