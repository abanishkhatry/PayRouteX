"""Switches for changing a processor while it runs. Every one needs the admin token."""

import secrets
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, ConfigDict, Field

from app.config import Settings
from app.faults import Fault

# auto_error=False lets us answer 401 ourselves when the header is missing.
admin_token = APIKeyHeader(name="X-Admin-Token", auto_error=False)


def require_admin(request: Request, token: Annotated[str | None, Depends(admin_token)]) -> None:
    expected: str = request.app.state.settings.admin_token.get_secret_value()
    # compare_digest takes the same time however much matches, so timing gives nothing away.
    if token is None or not secrets.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Missing or wrong admin token")


router = APIRouter(prefix="/admin", tags=["admin"], dependencies=[Depends(require_admin)])


class ConfigUpdate(BaseModel):
    """Only the fields you send are changed. A restart brings back the original values."""

    model_config = ConfigDict(extra="forbid")

    base_latency_ms: int | None = Field(default=None, ge=0, le=60_000)
    max_concurrency: int | None = Field(default=None, ge=1, le=1_000)
    approval_rate_domestic: int | None = Field(default=None, ge=0, le=100)
    approval_rate_international: int | None = Field(default=None, ge=0, le=100)


class CurrentConfig(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    base_latency_ms: int
    max_concurrency: int
    approval_rate_domestic: int
    approval_rate_international: int


@router.put("/config", response_model=CurrentConfig)
async def update_config(body: ConfigUpdate, request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    settings = settings.model_copy(update=body.model_dump(exclude_none=True))
    request.app.state.settings = settings
    return settings


@router.post("/faults")
async def turn_on_fault(body: Fault, request: Request) -> Fault:
    """Turn a fault on, replacing any that is already on."""
    request.app.state.faults.turn_on(body)
    return body


@router.delete("/faults", status_code=status.HTTP_204_NO_CONTENT)
async def turn_off_faults(request: Request) -> None:
    """Go back to normal."""
    request.app.state.faults.turn_off()
