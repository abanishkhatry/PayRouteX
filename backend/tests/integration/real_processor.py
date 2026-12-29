"""Private copies of the real processors, with their own ports and ledgers, so the ones started by
`make up` are not touched."""

import os
import signal
import socket
import sqlite3
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

PROCESSORS = Path(__file__).parents[3] / "processors"
ADMIN = {"X-Admin-Token": "test-only-admin-token"}


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


class RealProcessor:
    def __init__(
        self, processor_id: str, folder: Path, *, latency_ms: int = 0, max_concurrency: int = 10
    ) -> None:
        self.id = processor_id
        self.ledger_path = folder / f"{processor_id}.db"
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self._environment = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"} | {
            "PROCESSOR_ID": processor_id,
            "PROCESSOR_NAME": f"Processor {processor_id.upper()}",
            "PROCESSOR_BASE_LATENCY_MS": str(latency_ms),
            "PROCESSOR_MAX_CONCURRENCY": str(max_concurrency),
            "PROCESSOR_APPROVAL_RATE_DOMESTIC": "100",
            "PROCESSOR_APPROVAL_RATE_INTERNATIONAL": "100",
            "PROCESSOR_LEDGER_PATH": str(self.ledger_path),
            "PROCESSOR_ADMIN_TOKEN": ADMIN["X-Admin-Token"],
        }
        self._process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        command = ["uv", "run", "uvicorn", "app.main:create_app", "--factory"]
        self._process = subprocess.Popen(
            [*command, "--port", str(self.port), "--log-level", "critical"],
            cwd=PROCESSORS,
            env=self._environment,
            # Its own group, so that stopping it reaches uvicorn and not only uv.
            start_new_session=True,
        )

    def wait_until_ready(self) -> None:
        for _ in range(200):
            assert self._process is not None and self._process.poll() is None, "it stopped"
            try:
                httpx.get(f"{self.url}/health", timeout=1)
                return
            except httpx.TransportError:
                time.sleep(0.05)
        raise AssertionError("the processor did not start")

    def stop(self, how: signal.Signals = signal.SIGTERM) -> None:
        if self._process is not None:
            os.killpg(self._process.pid, how)
            self._process.wait(timeout=10)
            self._process = None

    async def set_fault(self, fault: dict[str, Any] | None) -> None:
        """None goes back to normal."""
        async with httpx.AsyncClient(base_url=self.url, headers=ADMIN) as client:
            if fault is None:
                response = await client.delete("/admin/faults")
            else:
                response = await client.post("/admin/faults", json=fault)
            response.raise_for_status()

    def ledger(self) -> dict[str, str]:
        """Outcome by request key, read from the file: what really happened."""
        connection = sqlite3.connect(self.ledger_path)
        try:
            return dict(connection.execute("SELECT request_key, outcome FROM entries"))
        finally:
            connection.close()


@contextmanager
def running(*processors: RealProcessor) -> Iterator[None]:
    try:
        for processor in processors:
            processor.start()
        for processor in processors:
            processor.wait_until_ready()
        yield
    finally:
        for processor in processors:
            processor.stop()
