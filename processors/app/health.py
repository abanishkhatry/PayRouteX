from typing import Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel

from app.faults import FaultMode

router = APIRouter()


class Health(BaseModel):
    status: Literal["ok", "unavailable"]
    processor_id: str
    name: str


@router.get("/health")
async def health(request: Request) -> Health:
    """Always answers 200, because Docker uses it to check the container itself. A simulated
    outage shows in "status"."""
    settings = request.app.state.settings
    fault = request.app.state.faults.current()
    unavailable = fault is not None and fault.mode is FaultMode.UNAVAILABLE
    return Health(
        status="unavailable" if unavailable else "ok",
        processor_id=settings.id,
        name=settings.name,
    )
