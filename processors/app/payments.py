"""Taking a charge, and looking one up later."""

import asyncio
import hashlib
import json
from datetime import datetime
from typing import Literal

from fastapi import APIRouter, HTTPException, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field
from starlette.types import Receive, Scope, Send

from app.behavior import decide, latency_seconds
from app.config import Settings
from app.faults import Fault, FaultMode, Faults
from app.ledger import Entry, Ledger, Outcome, RequestKeyConflictError

router = APIRouter(tags=["payments"])

OVERLOADED = "OVERLOADED"
TEMPORARILY_REFUSED = "TEMPORARILY_REFUSED"
PERMANENTLY_REFUSED = "PERMANENTLY_REFUSED"

# Faults that refuse a new charge, and the reason saved in the ledger.
REFUSALS = {
    FaultMode.OVERLOAD: OVERLOADED,
    FaultMode.TRANSIENT_REJECTION: TEMPORARILY_REFUSED,
    FaultMode.PERMANENT_REJECTION: PERMANENTLY_REFUSED,
}


class AuthorizeRequest(BaseModel):
    """Only a country and a network describe the card. "forbid" refuses anything else, such as
    a card number."""

    model_config = ConfigDict(extra="forbid")

    # Chosen by the caller, which must send the same one when it asks again.
    request_key: str = Field(pattern=r"^[A-Za-z0-9_-]{1,64}$", examples=["attempt-abc"])
    amount_minor: int = Field(gt=0, le=2_147_483_647, examples=[500])
    currency: str = Field(pattern=r"^[A-Z]{3}$", examples=["USD"])
    issuer_country: str = Field(pattern=r"^[A-Z]{2}$", examples=["NP"])
    network: Literal["VISA", "MASTERCARD"]


class Transaction(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    request_key: str
    transaction_id: str
    outcome: Outcome
    amount_minor: int
    currency: str
    created_at: datetime
    reason: str | None


def fingerprint(body: AuthorizeRequest) -> str:
    """The same details always give the same code, and different details a different one."""
    details = json.dumps([body.amount_minor, body.currency, body.issuer_country, body.network])
    return hashlib.sha256(details.encode()).hexdigest()


class DroppedConnection(Response):
    """Starts an answer and never finishes it, so the server closes the connection."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        headers = [(b"content-length", b"1")]
        await send({"type": "http.response.start", "status": 200, "headers": headers})


@router.post(
    "/authorize",
    response_model=Transaction,
    responses={
        400: {"model": Transaction, "description": "Refused for good. Not charged"},
        409: {"description": "Request key already used with different details"},
        503: {
            "model": Transaction,
            "description": "Refused for now. Not charged, and final for this key",
        },
    },
)
async def authorize(
    body: AuthorizeRequest, request: Request, response: Response
) -> Entry | Response:
    """Charge a pretend card. Asking again with the same key returns the first result."""
    settings: Settings = request.app.state.settings
    faults: Faults = request.app.state.faults
    fault = faults.for_charge(settings, body.request_key)
    mode = fault.mode if fault else None

    _refuse_if_unavailable(fault)
    if mode is FaultMode.SERVER_ERROR:
        return Response("Internal Server Error", status.HTTP_500_INTERNAL_SERVER_ERROR)
    if fault and mode is FaultMode.TIMEOUT:
        await _wait(request, fault.delay_seconds)
        return DroppedConnection()

    try:
        entry = await _find_or_charge(body, request, fault)
    except RequestKeyConflictError:
        raise HTTPException(
            status.HTTP_409_CONFLICT, "This request key was used with different details"
        ) from None

    # From here on the result is in the ledger, whatever the caller sees.
    if mode is FaultMode.LOST_RESPONSE:
        return DroppedConnection()
    if fault and mode is FaultMode.DELAYED_RESPONSE:
        await _wait(request, fault.delay_seconds)
    if entry.outcome is Outcome.REJECTED:
        response.status_code = (
            status.HTTP_400_BAD_REQUEST
            if entry.reason == PERMANENTLY_REFUSED
            else status.HTTP_503_SERVICE_UNAVAILABLE
        )
    return entry


def _refuse_if_unavailable(fault: Fault | None) -> None:
    if fault and fault.mode is FaultMode.UNAVAILABLE:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Processor unavailable")


async def _wait(request: Request, seconds: float) -> None:
    """Wait, but stop early if the caller hangs up, so abandoned requests do not pile up."""
    end = asyncio.get_running_loop().time() + seconds
    while (left := end - asyncio.get_running_loop().time()) > 0:
        if await request.is_disconnected():
            return
        await asyncio.sleep(min(left, 0.1))


async def _find_or_charge(body: AuthorizeRequest, request: Request, fault: Fault | None) -> Entry:
    settings: Settings = request.app.state.settings
    ledger: Ledger = request.app.state.ledger
    in_progress: dict[str, asyncio.Task[Entry]] = request.app.state.in_progress

    entry = await ledger.find(body.request_key)
    if entry is None:
        task = in_progress.get(body.request_key)
        if task is None and fault and fault.mode in REFUSALS:
            return await _record(ledger, body, Outcome.REJECTED, REFUSALS[fault.mode])
        if task is None and len(in_progress) >= settings.max_concurrency:
            # Recorded, so a late copy of this request can never charge after we said no.
            return await _record(ledger, body, Outcome.REJECTED, OVERLOADED)
        if task is None:
            delay = latency_seconds(settings, body.request_key, len(in_progress))
            if fault and fault.mode is FaultMode.EXTRA_LATENCY:
                delay += fault.delay_seconds
            outcome = (
                Outcome.DECLINED
                if fault and fault.mode is FaultMode.DECLINE
                else decide(settings, body.request_key, body.issuer_country)
            )
            task = asyncio.create_task(_charge(ledger, body, outcome, delay))
            in_progress[body.request_key] = task
            task.add_done_callback(lambda _: in_progress.pop(body.request_key))
        # A repeat of a charge already in progress waits for that one instead of starting again.
        # "shield" lets the charge finish even if this caller hangs up.
        entry = await asyncio.shield(task)
    if entry.fingerprint != fingerprint(body):
        raise RequestKeyConflictError(body.request_key)
    return entry


async def _charge(ledger: Ledger, body: AuthorizeRequest, outcome: Outcome, delay: float) -> Entry:
    await asyncio.sleep(delay)
    return await _record(ledger, body, outcome)


async def _record(
    ledger: Ledger, body: AuthorizeRequest, outcome: Outcome, reason: str | None = None
) -> Entry:
    # The result is on disk before we answer, so a crash in between cannot lose a charge.
    return await ledger.record(
        request_key=body.request_key,
        fingerprint=fingerprint(body),
        outcome=outcome,
        amount_minor=body.amount_minor,
        currency=body.currency,
        reason=reason,
    )


@router.get(
    "/transactions/{request_key}",
    response_model=Transaction,
    responses={404: {"description": "Nothing recorded for this key so far"}},
)
async def get_transaction(request_key: str, request: Request) -> Entry:
    """What happened to an earlier charge. Works during every fault except UNAVAILABLE."""
    faults: Faults = request.app.state.faults
    _refuse_if_unavailable(faults.for_charge(request.app.state.settings, request_key))
    ledger: Ledger = request.app.state.ledger
    entry = await ledger.find(request_key)
    if entry is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Transaction not found")
    return entry
