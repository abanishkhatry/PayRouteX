from typing import Literal

from fastapi import APIRouter, Request, Response, status
from pydantic import BaseModel

from app.core.health import run_checks

router = APIRouter(prefix="/health", tags=["health"])


class Liveness(BaseModel):
    status: Literal["ok"] = "ok"


class Readiness(BaseModel):
    status: Literal["ok", "degraded", "unavailable"]
    dependencies: dict[str, Literal["up", "down"]]


@router.get("/live")
async def live() -> Liveness:
    """The process is running. Checks no dependencies."""
    return Liveness()


@router.get("/ready", responses={503: {"model": Readiness}})
async def ready(request: Request, response: Response) -> Readiness:
    """Only Postgres is required: payments must stay correct without Redis or RabbitMQ."""
    results = await run_checks(
        request.app.state.health_checks,
        request.app.state.settings.health_check_timeout_seconds,
    )
    overall: Literal["ok", "degraded", "unavailable"]
    if not results["postgres"]:
        overall = "unavailable"
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    elif not all(results.values()):
        overall = "degraded"
    else:
        overall = "ok"
    return Readiness(
        status=overall,
        dependencies={name: "up" if up else "down" for name, up in results.items()},
    )
