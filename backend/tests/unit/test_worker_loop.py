import asyncio
from pathlib import Path

import pytest

from app.workers import loop


async def test_survives_problems_and_stops_when_asked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(loop, "HEARTBEAT", tmp_path / "heartbeat")
    stop = asyncio.Event()
    rounds = 0

    async def work() -> bool:
        nonlocal rounds
        rounds += 1
        if rounds == 1:
            raise OSError("Postgres is restarting")
        if rounds == 4:
            stop.set()
        # More to do, so it does not pause.
        return rounds in (2, 3)

    started = asyncio.get_running_loop().time()
    await loop.repeat(work, pause_seconds=0.1, stop=stop)
    assert rounds == 4
    assert 0.1 <= asyncio.get_running_loop().time() - started < 0.2
    assert loop.HEARTBEAT.exists()


async def test_stopping_does_not_wait_for_the_pause(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(loop, "HEARTBEAT", tmp_path / "heartbeat")
    stop = asyncio.Event()

    async def work() -> bool:
        return False

    asyncio.get_running_loop().call_later(0.05, stop.set)
    async with asyncio.timeout(1):
        await loop.repeat(work, pause_seconds=60, stop=stop)
