"""What goes wrong on a "very bad day": processors break, and customers are impatient."""

import asyncio
import signal
from random import Random
from typing import Any
from uuid import uuid4

from httpx import AsyncClient

from tests.integration.end_to_end import pay
from tests.integration.real_processor import RealProcessor

CUSTOMERS = 200
# Customers arrive, and processors break, for this long.
DAY_SECONDS = 5.0

CARDS = ["US-01", "US-01", "US-01", "UK-01", "DE-01", "IN-01", "JP-01", "NP-01"]
TOO_LATE_MS = 700
FAULTS: list[dict[str, Any]] = [
    {"mode": "UNAVAILABLE"},
    {"mode": "TRANSIENT_REJECTION"},
    {"mode": "TRANSIENT_REJECTION"},
    {"mode": "PERMANENT_REJECTION"},
    {"mode": "DECLINE"},
    {"mode": "OVERLOAD"},
    {"mode": "OVERLOAD"},
    {"mode": "SERVER_ERROR"},
    {"mode": "TIMEOUT", "delay_ms": TOO_LATE_MS},
    {"mode": "LOST_RESPONSE"},
    {"mode": "DELAYED_RESPONSE", "delay_ms": TOO_LATE_MS},
    {"mode": "EXTRA_LATENCY", "delay_ms": 200},
]


async def keep_breaking(processor: RealProcessor, random: Random, day_over: asyncio.Event) -> None:
    """One problem after another, with good moments in between."""
    # Starts with an outage and then refusals, so that breakers and failover always have work.
    for mode in ("SERVER_ERROR", "OVERLOAD"):
        await processor.set_fault({"mode": mode})
        await asyncio.sleep(0.7)
    while not day_over.is_set():
        what = random.random()
        if what < 0.1:
            # Killed in the middle of whatever it was doing.
            await asyncio.to_thread(processor.stop, signal.SIGKILL)
            await asyncio.sleep(random.uniform(0.1, 0.3))
            processor.start()
            await asyncio.to_thread(processor.wait_until_ready)
        elif what < 0.4:
            await processor.set_fault(None)
        else:
            await processor.set_fault(
                {**random.choice(FAULTS), "percentage": random.randint(40, 100)}
            )
        await asyncio.sleep(random.uniform(0.2, 0.5))
    await processor.set_fault(None)


async def customer(client: AsyncClient, request: dict[str, Any], random: Random) -> bool:
    """Pays once, twice at the same moment, twice under different keys, or loses the backend.
    Returns whether we ever answered."""
    answered = False
    await asyncio.sleep(random.uniform(0, DAY_SECONDS))
    what = random.random()
    sent = [asyncio.create_task(pay(client, request))]
    if what < 0.15:
        sent += [asyncio.create_task(pay(client, request)) for _ in range(2)]
    elif what < 0.25:
        other_key = {**request, "headers": {"Idempotency-Key": f"other-{uuid4()}"}}
        sent.append(asyncio.create_task(pay(client, other_key)))
    elif what < 0.45:
        # Everything stops wherever it was, as in a crash. Nothing more is saved.
        await asyncio.sleep(random.uniform(0, 0.3))
        sent[0].cancel()
    for response in await asyncio.gather(*sent, return_exceptions=True):
        if isinstance(response, asyncio.CancelledError):
            continue
        if isinstance(response, BaseException):
            raise response
        assert response.status_code in (200, 201, 409), response.text
        answered = True
    return answered
