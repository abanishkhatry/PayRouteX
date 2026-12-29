"""Runs the adapter against a real processor, with each fault turned on.

The processor is a private copy with its own port and ledger, so the ones started by `make up`
are not touched.
"""

import os
import socket
import subprocess
import time
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest

from app.processors.adapter import Charge, ChargeOutcome, HttpProcessorAdapter

pytestmark = pytest.mark.integration

PROCESSORS = Path(__file__).parents[3] / "processors"
ADMIN = {"X-Admin-Token": "test-only-admin-token"}


@pytest.fixture(scope="module")
def processor_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    environment = {key: value for key, value in os.environ.items() if key != "VIRTUAL_ENV"} | {
        "PROCESSOR_ID": "a",
        "PROCESSOR_NAME": "Processor A",
        "PROCESSOR_BASE_LATENCY_MS": "0",
        "PROCESSOR_MAX_CONCURRENCY": "10",
        "PROCESSOR_APPROVAL_RATE_DOMESTIC": "100",
        "PROCESSOR_APPROVAL_RATE_INTERNATIONAL": "100",
        "PROCESSOR_LEDGER_PATH": str(tmp_path_factory.mktemp("processor") / "ledger.db"),
        "PROCESSOR_ADMIN_TOKEN": ADMIN["X-Admin-Token"],
    }
    command = ["uv", "run", "uvicorn", "app.main:create_app", "--factory", "--port", str(port)]
    process = subprocess.Popen(
        [*command, "--log-level", "critical"], cwd=PROCESSORS, env=environment
    )
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(200):
            try:
                httpx.get(f"{url}/health", timeout=1)
                break
            except httpx.TransportError:
                assert process.poll() is None, "the processor stopped while starting"
                time.sleep(0.1)
        else:
            pytest.fail("the processor did not start")
        yield url
    finally:
        process.terminate()
        process.wait(timeout=10)


async def set_fault(processor_url: str, fault: dict[str, Any] | None) -> None:
    """None goes back to normal."""
    async with httpx.AsyncClient(base_url=processor_url, headers=ADMIN) as client:
        if fault is None:
            response = await client.delete("/admin/faults")
        else:
            response = await client.post("/admin/faults", json=fault)
        response.raise_for_status()


@pytest.fixture
async def adapter(processor_url: str) -> AsyncIterator[HttpProcessorAdapter]:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        closed_port = probe.getsockname()[1]
    adapter = HttpProcessorAdapter(
        {"a": processor_url, "stopped": f"http://127.0.0.1:{closed_port}"},
        connect_timeout_seconds=1,
        total_timeout_seconds=0.5,
    )
    yield adapter
    await adapter.aclose()
    await set_fault(processor_url, None)


def new_charge() -> Charge:
    return Charge(
        request_key=str(uuid4()),
        amount_minor=500,
        currency="USD",
        issuer_country="NP",
        network="VISA",
    )


async def test_normal_charge(adapter: HttpProcessorAdapter) -> None:
    charge = new_charge()
    assert await adapter.look_up("a", charge) is None
    result = await adapter.authorize("a", charge)
    assert result.outcome is ChargeOutcome.APPROVED
    assert result.transaction_id

    # Sending it again and looking it up both find the same charge.
    again = await adapter.authorize("a", charge)
    found = await adapter.look_up("a", charge)
    assert found is not None
    assert again.transaction_id == found.transaction_id == result.transaction_id


@pytest.mark.parametrize(
    ("fault", "outcome", "reason", "truth"),
    [
        # The label, then what the ledger says once the fault is over.
        ({"mode": "DECLINE"}, "DECLINED", None, "DECLINED"),
        ({"mode": "OVERLOAD"}, "NOT_CHARGED", "OVERLOADED", "NOT_CHARGED"),
        (
            {"mode": "TRANSIENT_REJECTION"},
            "NOT_CHARGED",
            "TEMPORARILY_REFUSED",
            "NOT_CHARGED",
        ),
        (
            {"mode": "PERMANENT_REJECTION"},
            "NOT_CHARGED",
            "PERMANENTLY_REFUSED",
            "NOT_CHARGED",
        ),
        ({"mode": "EXTRA_LATENCY", "delay_ms": 100}, "APPROVED", None, "APPROVED"),
        ({"mode": "UNAVAILABLE"}, "UNKNOWN", "UNCLEAR_REPLY", None),
        ({"mode": "SERVER_ERROR"}, "UNKNOWN", "UNCLEAR_REPLY", None),
        ({"mode": "TIMEOUT"}, "UNKNOWN", "TIMED_OUT", None),
        ({"mode": "DELAYED_RESPONSE"}, "UNKNOWN", "TIMED_OUT", "APPROVED"),
        ({"mode": "LOST_RESPONSE"}, "UNKNOWN", "CONNECTION_LOST", "APPROVED"),
    ],
    ids=lambda value: value["mode"] if isinstance(value, dict) else "",
)
async def test_every_fault(
    adapter: HttpProcessorAdapter,
    processor_url: str,
    fault: dict[str, Any],
    outcome: str,
    reason: str | None,
    truth: str | None,
) -> None:
    await set_fault(processor_url, fault)
    charge = new_charge()
    result = await adapter.authorize("a", charge)
    assert (result.outcome, result.reason) == (outcome, reason)

    await set_fault(processor_url, None)
    found = await adapter.look_up("a", charge)
    assert (found.outcome if found else None) == truth


async def test_stopped_processor(adapter: HttpProcessorAdapter) -> None:
    result = await adapter.authorize("stopped", new_charge())
    assert (result.outcome, result.reason) == (ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT")
    found = await adapter.look_up("stopped", new_charge())
    assert found is not None
    assert found.outcome is ChargeOutcome.UNKNOWN
