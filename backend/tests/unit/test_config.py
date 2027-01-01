import pytest
from pydantic import ValidationError

from app.core.config import Settings


def test_missing_service_url_stops_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    names = {
        "database_url",
        "redis_url",
        "rabbitmq_url",
        "processor_a_url",
        "processor_b_url",
        "processor_c_url",
    }
    for name in names:
        monkeypatch.delenv(name.upper(), raising=False)

    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)

    missing = {e["loc"][0] for e in error.value.errors()}
    assert missing == names


def test_unknown_routing_policy_stops_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ROUTING_POLICY", "CHEAPEST")
    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)
    assert "routing_policy" in {e["loc"][0] for e in error.value.errors()}
