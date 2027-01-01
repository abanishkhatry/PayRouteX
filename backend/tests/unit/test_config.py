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


def test_short_admin_token_stops_startup_without_being_printed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ADMIN_TOKEN", "hunter2")
    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)
    assert "admin_token" in {e["loc"][0] for e in error.value.errors()}
    assert "hunter2" not in str(error.value)


def test_lease_must_outlast_the_call(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROCESSOR_TOTAL_TIMEOUT_SECONDS", "20")
    with pytest.raises(ValidationError, match="ATTEMPT_LEASE_SECONDS must be at least 3 times"):
        Settings()
    monkeypatch.setenv("ATTEMPT_LEASE_SECONDS", "60")
    assert Settings().attempt_lease_seconds == 60
