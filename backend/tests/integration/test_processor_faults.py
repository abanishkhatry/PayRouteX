"""Runs the adapter against a real processor, with each fault turned on."""

from collections.abc import AsyncIterator, Iterator
from typing import Any
from uuid import uuid4

import pytest

from app.processors.adapter import Charge, ChargeOutcome, HttpProcessorAdapter
from tests.integration.real_processor import RealProcessor, free_port, running

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def processor(tmp_path_factory: pytest.TempPathFactory) -> Iterator[RealProcessor]:
    processor = RealProcessor("a", tmp_path_factory.mktemp("processor"))
    with running(processor):
        yield processor


@pytest.fixture
async def adapter(processor: RealProcessor) -> AsyncIterator[HttpProcessorAdapter]:
    adapter = HttpProcessorAdapter(
        {"a": processor.url, "stopped": f"http://127.0.0.1:{free_port()}"},
        connect_timeout_seconds=1,
        total_timeout_seconds=0.5,
    )
    yield adapter
    await adapter.aclose()
    await processor.set_fault(None)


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
    processor: RealProcessor,
    fault: dict[str, Any],
    outcome: str,
    reason: str | None,
    truth: str | None,
) -> None:
    await processor.set_fault(fault)
    charge = new_charge()
    result = await adapter.authorize("a", charge)
    assert (result.outcome, result.reason) == (outcome, reason)

    await processor.set_fault(None)
    found = await adapter.look_up("a", charge)
    assert (found.outcome if found else None) == truth


async def test_stopped_processor(adapter: HttpProcessorAdapter) -> None:
    result = await adapter.authorize("stopped", new_charge())
    assert (result.outcome, result.reason) == (ChargeOutcome.NOT_CHARGED, "COULD_NOT_CONNECT")
    found = await adapter.look_up("stopped", new_charge())
    assert found is not None
    assert found.outcome is ChargeOutcome.UNKNOWN
