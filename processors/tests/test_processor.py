from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError

from app.config import Settings
from app.main import create_app

CONFIG_DIR = Path(__file__).parents[1] / "config"


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for field in Settings.model_fields:
        monkeypatch.delenv(f"PROCESSOR_{field.upper()}", raising=False)


@pytest.mark.parametrize("processor_id", ["a", "b", "c"])
async def test_each_processor_reports_its_own_identity(processor_id: str) -> None:
    app = create_app(Settings(_env_file=CONFIG_DIR / f"{processor_id}.env"))
    async with AsyncClient(transport=ASGITransport(app), base_url="http://test") as client:
        response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "processor_id": processor_id,
        "name": f"Processor {processor_id.upper()}",
    }


def test_missing_settings_stop_startup() -> None:
    with pytest.raises(ValidationError):
        create_app()
