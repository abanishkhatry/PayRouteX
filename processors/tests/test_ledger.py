import asyncio
import signal
import sqlite3
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from app.config import Settings
from app.ledger import Entry, Ledger, Outcome, RequestKeyConflictError
from app.main import create_app


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "new-folder" / "ledger.db"


@pytest.fixture
async def ledger(path: Path) -> AsyncIterator[Ledger]:
    ledger = await Ledger.open(path)
    yield ledger
    await ledger.close()


async def record(
    ledger: Ledger, outcome: Outcome = Outcome.APPROVED, fingerprint: str = "same"
) -> Entry:
    return await ledger.record(
        request_key="attempt-1",
        fingerprint=fingerprint,
        outcome=outcome,
        amount_minor=500,
        currency="USD",
    )


async def test_recorded_entry_can_be_found(ledger: Ledger) -> None:
    entry = await record(ledger)
    assert await ledger.find("attempt-1") == entry
    assert (entry.outcome, entry.amount_minor, entry.currency) == (Outcome.APPROVED, 500, "USD")


async def test_unknown_key_is_not_found(ledger: Ledger) -> None:
    assert await ledger.find("never-seen") is None


async def test_first_outcome_is_final(ledger: Ledger) -> None:
    first = await record(ledger, Outcome.REJECTED)
    assert await record(ledger, Outcome.APPROVED) == first


async def test_same_key_with_different_details_is_a_conflict(ledger: Ledger) -> None:
    first = await record(ledger)
    with pytest.raises(RequestKeyConflictError):
        await record(ledger, fingerprint="different")
    assert await ledger.find("attempt-1") == first


async def test_simultaneous_duplicates_create_one_entry(ledger: Ledger, path: Path) -> None:
    entries = await asyncio.gather(*(record(ledger) for _ in range(100)))
    assert len({entry.transaction_id for entry in entries}) == 1
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT count(*) FROM entries").fetchone() == (1,)


async def test_entry_survives_a_killed_process(path: Path) -> None:
    script = f"""
import asyncio, os, signal
from pathlib import Path
from app.ledger import Ledger, Outcome

async def main():
    ledger = await Ledger.open(Path({str(path)!r}))
    await ledger.record(request_key="attempt-1", fingerprint="same",
                        outcome=Outcome.APPROVED, amount_minor=500, currency="USD")
    os.kill(os.getpid(), signal.SIGKILL)

asyncio.run(main())
"""
    killed = await asyncio.to_thread(
        subprocess.run, [sys.executable, "-c", script], cwd=Path(__file__).parents[1], timeout=30
    )
    assert killed.returncode == -signal.SIGKILL

    reopened = await Ledger.open(path)
    try:
        entry = await reopened.find("attempt-1")
    finally:
        await reopened.close()
    assert entry is not None
    assert entry.outcome is Outcome.APPROVED


async def test_app_opens_its_ledger_on_startup(path: Path) -> None:
    app = create_app(
        Settings(id="a", name="Processor A", base_latency_ms=0, max_concurrency=1, ledger_path=path)
    )
    async with app.router.lifespan_context(app):
        assert await app.state.ledger.find("never-seen") is None
    assert await asyncio.to_thread(path.exists)
