import pytest
from pydantic import ValidationError

from app.core.config import Settings


def test_missing_service_url_stops_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("DATABASE_URL", "REDIS_URL", "RABBITMQ_URL"):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)

    missing = {e["loc"][0] for e in error.value.errors()}
    assert missing == {"database_url", "redis_url", "rabbitmq_url"}
