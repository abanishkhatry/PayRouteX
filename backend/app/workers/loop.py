"""What every background program needs: repeat something, survive problems, and stop cleanly."""

import asyncio
import contextlib
import logging
import signal
import tempfile
from collections.abc import Awaitable, Callable
from pathlib import Path

logger = logging.getLogger(__name__)

# Touched every few seconds. The container's health check looks at how old it is.
HEARTBEAT = Path(tempfile.gettempdir()) / "payroutex-heartbeat"


def stop_on_signal() -> asyncio.Event:
    """Set when Docker, or Ctrl+C, asks the program to stop."""
    stop = asyncio.Event()
    for name in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(name, stop.set)
    return stop


def beat() -> None:
    """Show that the program is not stuck."""
    HEARTBEAT.touch()


async def repeat(
    work: Callable[[], Awaitable[bool]], *, pause_seconds: float, stop: asyncio.Event
) -> None:
    """Run "work" until stopped. Pauses between rounds, unless it returns True for "more to do"."""
    while not stop.is_set():
        more = False
        try:
            more = await work()
        except Exception as error:
            # For example, Postgres is restarting. The work is still there for the next round.
            # Only the type is logged: driver messages can contain connection details.
            logger.error("A round failed", extra={"error_type": type(error).__name__})
        beat()
        if not more:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), pause_seconds)
