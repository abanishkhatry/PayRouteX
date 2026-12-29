import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import create_app

ADMIN_TOKEN = "test-only-admin-token"

CHARGE: dict[str, Any] = {
    "request_key": "attempt-1",
    "amount_minor": 500,
    "currency": "USD",
    "issuer_country": "NP",
    "network": "VISA",
}


@asynccontextmanager
async def running_processor(ledger_path: Path, **changes: Any) -> AsyncIterator[AsyncClient]:
    values: dict[str, Any] = {
        "id": "a",
        "name": "Processor A",
        "base_latency_ms": 0,
        "max_concurrency": 10,
        "approval_rate_domestic": 100,
        "approval_rate_international": 100,
        "ledger_path": ledger_path,
        "admin_token": ADMIN_TOKEN,
        **changes,
    }
    app = create_app(Settings(**values))
    async with (
        app.router.lifespan_context(app),
        AsyncClient(transport=ASGITransport(app), base_url="http://test") as client,
    ):
        yield client


def count_charges(ledger_path: Path) -> int:
    """Reads the file directly, so it sees only what was really saved."""
    connection = sqlite3.connect(ledger_path)
    try:
        count: int = connection.execute("SELECT count(*) FROM entries").fetchone()[0]
        return count
    finally:
        connection.close()
