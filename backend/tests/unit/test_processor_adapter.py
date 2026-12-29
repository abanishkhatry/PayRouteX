import asyncio
import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from app.processors.adapter import Charge, ChargeOutcome, ChargeResult, HttpProcessorAdapter

CHARGE = Charge(
    request_key="attempt-1",
    amount_minor=500,
    currency="USD",
    issuer_country="NP",
    network="VISA",
)
REPLY: dict[str, Any] = {
    "request_key": "attempt-1",
    "transaction_id": "tx-1",
    "outcome": "APPROVED",
    "amount_minor": 500,
    "currency": "USD",
    "created_at": "2026-12-28T00:00:00Z",
    "reason": None,
}
REJECTED = REPLY | {"outcome": "REJECTED", "reason": "OVERLOADED"}


def adapter_with(
    handler: Callable[[httpx.Request], Any], total_timeout_seconds: float = 1
) -> HttpProcessorAdapter:
    return HttpProcessorAdapter(
        {"c": "http://processor-c"},
        connect_timeout_seconds=1,
        total_timeout_seconds=total_timeout_seconds,
        transport=httpx.MockTransport(handler),
    )


async def authorize(handler: Callable[[httpx.Request], Any]) -> ChargeResult:
    return await adapter_with(handler).authorize("c", CHARGE)


async def test_sends_what_the_processor_expects() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=REPLY)

    result = await authorize(handler)
    assert [(r.method, str(r.url)) for r in requests] == [("POST", "http://processor-c/authorize")]
    assert json.loads(requests[0].content) == {
        "request_key": "attempt-1",
        "amount_minor": 500,
        "currency": "USD",
        "issuer_country": "NP",
        "network": "VISA",
    }
    assert (result.outcome, result.transaction_id) == (ChargeOutcome.APPROVED, "tx-1")
    assert (result.reason, result.http_status) == (None, 200)


@pytest.mark.parametrize(
    ("status", "reply", "outcome"),
    [
        (200, REPLY, ChargeOutcome.APPROVED),
        (200, REPLY | {"outcome": "DECLINED"}, ChargeOutcome.DECLINED),
        (503, REJECTED, ChargeOutcome.NOT_CHARGED),
        (400, REJECTED, ChargeOutcome.NOT_CHARGED),
    ],
)
async def test_clear_replies(status: int, reply: dict[str, Any], outcome: ChargeOutcome) -> None:
    result = await authorize(lambda _: httpx.Response(status, json=reply))
    assert (result.outcome, result.reason) == (outcome, reply["reason"])


@pytest.mark.parametrize(
    ("status", "content"),
    [
        (500, b"Internal Server Error"),
        (503, b'{"detail": "Processor unavailable"}'),
        (503, b""),
        (502, b"<html>Bad Gateway</html>"),
        (404, b'{"detail": "Not Found"}'),
        (409, b'{"detail": "This request key was used with different details"}'),
        (422, b'{"detail": []}'),
        (302, b""),
        (200, b""),
        (200, b'{"outcome": "APPROVED"}'),
        # Answers that contradict themselves.
        (500, json.dumps(REPLY).encode()),
        (200, json.dumps(REJECTED).encode()),
        (500, json.dumps(REJECTED).encode()),
        # Answers about some other charge.
        (200, json.dumps(REPLY | {"request_key": "attempt-2"}).encode()),
        (200, json.dumps(REPLY | {"amount_minor": 501}).encode()),
        (200, json.dumps(REPLY | {"currency": "EUR"}).encode()),
        (503, json.dumps(REJECTED | {"request_key": "attempt-2"}).encode()),
        # Answers we do not understand.
        (200, json.dumps(REPLY | {"outcome": "MAYBE"}).encode()),
        (200, json.dumps(REPLY | {"amount_minor": "500"}).encode()),
        (200, json.dumps(REPLY | {"transaction_id": ""}).encode()),
    ],
)
async def test_anything_unclear_is_unknown(status: int, content: bytes) -> None:
    result = await authorize(lambda _: httpx.Response(status, content=content))
    assert result.outcome is ChargeOutcome.UNKNOWN
    assert (result.reason, result.http_status) == ("UNCLEAR_REPLY", status)


@pytest.mark.parametrize(
    ("error", "outcome", "reason"),
    [
        # The request never left.
        (httpx.ConnectError("x"), ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT"),
        (httpx.ConnectTimeout("x"), ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT"),
        (httpx.PoolTimeout("x"), ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT"),
        # It may have arrived.
        (httpx.ReadTimeout("x"), ChargeOutcome.UNKNOWN, "TIMED_OUT"),
        (httpx.WriteTimeout("x"), ChargeOutcome.UNKNOWN, "TIMED_OUT"),
        (httpx.ReadError("x"), ChargeOutcome.UNKNOWN, "CONNECTION_LOST"),
        (httpx.WriteError("x"), ChargeOutcome.UNKNOWN, "CONNECTION_LOST"),
        (httpx.RemoteProtocolError("x"), ChargeOutcome.UNKNOWN, "CONNECTION_LOST"),
    ],
)
async def test_no_reply(error: httpx.RequestError, outcome: ChargeOutcome, reason: str) -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise error

    result = await authorize(handler)
    assert (result.outcome, result.reason) == (outcome, reason)
    assert calls == 1, "the adapter must never retry by itself"

    # Failing to look a charge up says nothing about it, whatever went wrong.
    looked_up = await adapter_with(handler).look_up("c", CHARGE)
    assert looked_up is not None
    assert (looked_up.outcome, looked_up.reason) == (ChargeOutcome.UNKNOWN, "LOOK_UP_FAILED")


async def test_total_time_limit() -> None:
    async def slow(_: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return httpx.Response(200, json=REPLY)

    result = await adapter_with(slow, total_timeout_seconds=0.05).authorize("c", CHARGE)
    assert (result.outcome, result.reason) == (ChargeOutcome.UNKNOWN, "TIMED_OUT")
    assert 40 <= result.latency_ms < 1000


@pytest.mark.parametrize(
    ("status", "reply", "outcome"),
    [
        (200, REPLY, ChargeOutcome.APPROVED),
        (200, REPLY | {"outcome": "DECLINED"}, ChargeOutcome.DECLINED),
        (200, REJECTED, ChargeOutcome.NOT_CHARGED),
        (200, REPLY | {"amount_minor": 501}, ChargeOutcome.UNKNOWN),
        (503, {"detail": "Processor unavailable"}, ChargeOutcome.UNKNOWN),
    ],
)
async def test_look_up(status: int, reply: dict[str, Any], outcome: ChargeOutcome) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("GET", "/transactions/attempt-1")
        return httpx.Response(status, json=reply)

    result = await adapter_with(handler).look_up("c", CHARGE)
    assert result is not None
    assert result.outcome is outcome


async def test_look_up_finds_nothing_so_far() -> None:
    adapter = adapter_with(lambda _: httpx.Response(404, json={"detail": "x"}))
    assert await adapter.look_up("c", CHARGE) is None
