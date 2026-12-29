"""Taking a charge, and looking one up later."""

import hashlib
import json
from datetime import datetime
from typing import Literal

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, Field

from app.ledger import Entry, Ledger, Outcome, RequestKeyConflictError

router = APIRouter(tags=["payments"])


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


def fingerprint(body: AuthorizeRequest) -> str:
    """The same details always give the same code, and different details a different one."""
    details = json.dumps([body.amount_minor, body.currency, body.issuer_country, body.network])
    return hashlib.sha256(details.encode()).hexdigest()


@router.post(
    "/authorize",
    response_model=Transaction,
    responses={409: {"description": "Request key already used with different details"}},
)
async def authorize(body: AuthorizeRequest, request: Request) -> Entry:
    """Charge a pretend card. Asking again with the same key returns the first result."""
    ledger: Ledger = request.app.state.ledger
    try:
        # The result is on disk before we answer, so a crash in between cannot lose a charge.
        return await ledger.record(
            request_key=body.request_key,
            fingerprint=fingerprint(body),
            outcome=Outcome.APPROVED,
            amount_minor=body.amount_minor,
            currency=body.currency,
        )
    except RequestKeyConflictError:
        raise HTTPException(
            status.HTTP_409_CONFLICT, "This request key was used with different details"
        ) from None


@router.get(
    "/transactions/{request_key}",
    response_model=Transaction,
    responses={404: {"description": "Nothing recorded for this key so far"}},
)
async def get_transaction(request_key: str, request: Request) -> Entry:
    """What happened to an earlier charge."""
    ledger: Ledger = request.app.state.ledger
    entry = await ledger.find(request_key)
    if entry is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Transaction not found")
    return entry
