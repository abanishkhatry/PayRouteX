from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """What makes one processor different from another. Values are simulated.

    Nothing has a default, so a processor can't start with a half-filled identity.
    """

    model_config = SettingsConfigDict(env_prefix="PROCESSOR_", extra="ignore")

    id: str = Field(pattern=r"^[a-z]+$")
    name: str = Field(min_length=1)
    base_latency_ms: int = Field(ge=0)
    max_concurrency: int = Field(ge=1)
    # Percentages. "Domestic" means a card issued in the US, where the shop is.
    approval_rate_domestic: int = Field(ge=0, le=100)
    approval_rate_international: int = Field(ge=0, le=100)
    ledger_path: Path
