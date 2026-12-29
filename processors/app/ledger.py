"""The processor's durable record of every payment it has decided.

PayRouteX asks this ledger what happened after a lost reply, so two rules matter:
an outcome is on disk before anyone is told about it, and it never changes afterwards.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Self
from uuid import uuid4

import aiosqlite


class Outcome(StrEnum):
    APPROVED = "APPROVED"
    DECLINED = "DECLINED"
    REJECTED = "REJECTED"  # refused before charging, and final for this request key


@dataclass(frozen=True)
class Entry:
    request_key: str
    fingerprint: str
    transaction_id: str
    outcome: Outcome
    amount_minor: int
    currency: str
    created_at: datetime
    reason: str | None  # why a charge was REJECTED


class RequestKeyConflictError(Exception):
    """The request key was already used for a payment with different details."""


_SCHEMA = """
CREATE TABLE IF NOT EXISTS entries (
    request_key    TEXT PRIMARY KEY,
    fingerprint    TEXT NOT NULL,
    transaction_id TEXT NOT NULL UNIQUE,
    outcome        TEXT NOT NULL CHECK (outcome IN ('APPROVED', 'DECLINED', 'REJECTED')),
    amount_minor   INTEGER NOT NULL CHECK (amount_minor > 0),
    currency       TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    reason         TEXT
) STRICT
"""


class Ledger:
    def __init__(self, connection: aiosqlite.Connection) -> None:
        self._connection = connection

    @classmethod
    async def open(cls, path: Path) -> Self:
        path.parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None commits each statement on its own, so requests sharing
        # this connection can never end up inside each other's transaction.
        connection = await aiosqlite.connect(path, isolation_level=None)
        try:
            await connection.execute("PRAGMA journal_mode = WAL")
            # Wait for the disk on every write, so a recorded charge survives a crash.
            await connection.execute("PRAGMA synchronous = FULL")
            await connection.execute(_SCHEMA)
            await cls._add_missing_reason_column(connection)
        except BaseException:
            await connection.close()
            raise
        return cls(connection)

    @staticmethod
    async def _add_missing_reason_column(connection: aiosqlite.Connection) -> None:
        """Ledgers created before "reason" existed get the column and keep their entries."""
        async with connection.execute("PRAGMA table_info(entries)") as cursor:
            columns = {row[1] async for row in cursor}
        if "reason" not in columns:
            await connection.execute("ALTER TABLE entries ADD COLUMN reason TEXT")

    async def close(self) -> None:
        await self._connection.close()

    async def record(
        self,
        *,
        request_key: str,
        fingerprint: str,
        outcome: Outcome,
        amount_minor: int,
        currency: str,
        reason: str | None = None,
    ) -> Entry:
        """Record an outcome and return the entry that stands for this key.

        If the key already has an entry, that one wins and the new outcome is discarded.
        """
        await self._connection.execute(
            "INSERT INTO entries VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT (request_key) DO NOTHING",
            (
                request_key,
                fingerprint,
                str(uuid4()),
                outcome.value,
                amount_minor,
                currency,
                datetime.now(UTC).isoformat(),
                reason,
            ),
        )
        entry = await self.find(request_key)
        assert entry is not None, "entries are never deleted"
        if entry.fingerprint != fingerprint:
            raise RequestKeyConflictError(request_key)
        return entry

    async def find(self, request_key: str) -> Entry | None:
        async with self._connection.execute(
            "SELECT request_key, fingerprint, transaction_id, outcome, amount_minor, currency,"
            " created_at, reason FROM entries WHERE request_key = ?",
            (request_key,),
        ) as cursor:
            row = await cursor.fetchone()
        if row is None:
            return None
        return Entry(
            request_key=row[0],
            fingerprint=row[1],
            transaction_id=row[2],
            outcome=Outcome(row[3]),
            amount_minor=row[4],
            currency=row[5],
            created_at=datetime.fromisoformat(row[6]),
            reason=row[7],
        )
