"""Asks a processor to charge a card and says what its reply means.

A wrong "not charged" can make a customer pay twice, so it needs proof: the processor says it
recorded a refusal, or our request never left. Anything unclear is UNKNOWN.

The adapter does not choose the processor, retry, or save anything.
"""

import asyncio
import time
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal, Protocol

import httpx
from pydantic import BaseModel, Field, ValidationError

TIMED_OUT = "TIMED_OUT"
COULD_NOT_CONNECT = "COULD_NOT_CONNECT"
# The processors' own word for being full.
OVERLOADED = "OVERLOADED"


class ChargeOutcome(StrEnum):
    APPROVED = "APPROVED"
    DECLINED = "DECLINED"
    NOT_CHARGED = "NOT_CHARGED"
    UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class Charge:
    # The same key must be sent if this charge is ever sent again.
    request_key: str
    amount_minor: int
    currency: str
    issuer_country: str
    network: str


@dataclass(frozen=True)
class ChargeResult:
    outcome: ChargeOutcome
    latency_ms: int
    # The processor's own ID for the charge, if it gave one.
    transaction_id: str | None = None
    # Why, when the outcome is NOT_CHARGED or UNKNOWN.
    reason: str | None = None
    http_status: int | None = None


class ProcessorAdapter(Protocol):
    """What the rest of the app relies on, so tests can use a pretend one."""

    async def authorize(self, processor_id: str, charge: Charge) -> ChargeResult: ...

    async def look_up(self, processor_id: str, charge: Charge) -> ChargeResult | None: ...


class _Reply(BaseModel):
    """What a processor must send for us to trust its answer."""

    request_key: str
    transaction_id: str = Field(min_length=1, max_length=64)
    outcome: Literal["APPROVED", "DECLINED", "REJECTED"]
    amount_minor: int = Field(strict=True)
    currency: str
    reason: str | None = Field(default=None, max_length=64)


_MEANING = {
    "APPROVED": ChargeOutcome.APPROVED,
    "DECLINED": ChargeOutcome.DECLINED,
    # The processor recorded a refusal, so this key can never be charged later.
    "REJECTED": ChargeOutcome.NOT_CHARGED,
}

# The statuses each outcome may arrive with. Any other pairing contradicts itself.
_AUTHORIZE_STATUSES = {"APPROVED": {200}, "DECLINED": {200}, "REJECTED": {400, 503}}
_LOOK_UP_STATUSES = {"APPROVED": {200}, "DECLINED": {200}, "REJECTED": {200}}


class HttpProcessorAdapter:
    def __init__(
        self,
        urls: Mapping[str, str],
        *,
        connect_timeout_seconds: float,
        total_timeout_seconds: float,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._urls = urls
        self._total_timeout_seconds = total_timeout_seconds
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(total_timeout_seconds, connect=connect_timeout_seconds),
            # Drop idle connections before the processor does (it waits 5 seconds). Otherwise a
            # charge could be sent just as one closes, and end up UNKNOWN for no good reason.
            limits=httpx.Limits(max_connections=100, keepalive_expiry=2),
            # Ignore proxy settings on this computer: talk to the processor directly.
            trust_env=False,
            transport=transport,
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def authorize(self, processor_id: str, charge: Charge) -> ChargeResult:
        """Send the charge once and say what happened."""
        started = time.monotonic()
        try:
            response = await self._send(
                "POST",
                f"{self._urls[processor_id]}/authorize",
                json={
                    "request_key": charge.request_key,
                    "amount_minor": charge.amount_minor,
                    "currency": charge.currency,
                    "issuer_country": charge.issuer_country,
                    "network": charge.network,
                },
            )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            # No connection was opened, so nothing was sent and nothing can have been charged.
            return _without_reply(ChargeOutcome.NOT_CHARGED, COULD_NOT_CONNECT, started)
        except (httpx.TimeoutException, TimeoutError):
            return _without_reply(ChargeOutcome.UNKNOWN, TIMED_OUT, started)
        except httpx.RequestError:
            return _without_reply(ChargeOutcome.UNKNOWN, "CONNECTION_LOST", started)
        return _read_reply(response, charge, _AUTHORIZE_STATUSES, started)

    async def look_up(self, processor_id: str, charge: Charge) -> ChargeResult | None:
        """What the processor recorded for an earlier charge.

        None means nothing is recorded so far. It does not mean "not charged", because a slow
        request may still arrive.
        """
        started = time.monotonic()
        try:
            response = await self._send(
                "GET", f"{self._urls[processor_id]}/transactions/{charge.request_key}"
            )
        except (httpx.RequestError, TimeoutError):
            # Failing to ask tells us nothing about the charge, even if we could not connect.
            return _without_reply(ChargeOutcome.UNKNOWN, "LOOK_UP_FAILED", started)
        if response.status_code == httpx.codes.NOT_FOUND:
            return None
        return _read_reply(response, charge, _LOOK_UP_STATUSES, started)

    async def _send(
        self, method: str, url: str, json: Mapping[str, object] | None = None
    ) -> httpx.Response:
        # httpx limits each stage separately. This limits the whole exchange.
        async with asyncio.timeout(self._total_timeout_seconds):
            return await self._client.request(method, url, json=json)


def _read_reply(
    response: httpx.Response,
    charge: Charge,
    allowed_statuses: Mapping[str, set[int]],
    started: float,
) -> ChargeResult:
    try:
        reply = _Reply.model_validate_json(response.content)
    except ValidationError:
        reply = None
    if (
        reply is None
        or response.status_code not in allowed_statuses[reply.outcome]
        # An answer about some other charge says nothing about ours.
        or reply.request_key != charge.request_key
        or reply.amount_minor != charge.amount_minor
        or reply.currency != charge.currency
    ):
        return ChargeResult(
            outcome=ChargeOutcome.UNKNOWN,
            latency_ms=_ms_since(started),
            reason="UNCLEAR_REPLY",
            http_status=response.status_code,
        )
    return ChargeResult(
        outcome=_MEANING[reply.outcome],
        latency_ms=_ms_since(started),
        transaction_id=reply.transaction_id,
        reason=reply.reason,
        http_status=response.status_code,
    )


def _without_reply(outcome: ChargeOutcome, reason: str, started: float) -> ChargeResult:
    return ChargeResult(outcome=outcome, latency_ms=_ms_since(started), reason=reason)


def _ms_since(started: float) -> int:
    return round((time.monotonic() - started) * 1000)
