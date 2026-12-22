from typing import Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel

router = APIRouter()


class Health(BaseModel):
    status: Literal["ok"] = "ok"
    processor_id: str
    name: str


@router.get("/health")
async def health(request: Request) -> Health:
    settings = request.app.state.settings
    return Health(processor_id=settings.id, name=settings.name)
