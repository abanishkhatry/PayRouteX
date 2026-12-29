"""Ways to make this processor misbehave on purpose, one at a time.

Faults live in memory, so a restart clears them. They change what callers see, but the ledger
always records what really happened.
"""

import time
from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.behavior import number_from_key
from app.config import Settings


class FaultMode(StrEnum):
    # Nothing is charged.
    UNAVAILABLE = "UNAVAILABLE"  # answers 503 to everything and records nothing
    TRANSIENT_REJECTION = "TRANSIENT_REJECTION"  # refused for now, final for this key
    PERMANENT_REJECTION = "PERMANENT_REJECTION"  # refused for good
    DECLINE = "DECLINE"  # the card's bank says no
    OVERLOAD = "OVERLOAD"  # acts as if it is full
    # Nothing is charged, but the caller cannot know that.
    SERVER_ERROR = "SERVER_ERROR"  # a bare 500
    TIMEOUT = "TIMEOUT"  # never answers
    # The charge is processed and recorded, but the caller does not hear about it in time.
    LOST_RESPONSE = "LOST_RESPONSE"  # the connection drops instead of answering
    DELAYED_RESPONSE = "DELAYED_RESPONSE"  # the answer comes very late
    # Everything works, only slower.
    EXTRA_LATENCY = "EXTRA_LATENCY"


# How long each waits, in milliseconds, unless the caller says otherwise.
DEFAULT_DELAYS_MS = {
    FaultMode.EXTRA_LATENCY: 1_000,
    FaultMode.DELAYED_RESPONSE: 10_000,
    FaultMode.TIMEOUT: 30_000,
}


class Fault(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: FaultMode
    percentage: int = Field(default=100, ge=1, le=100, description="Share of charges affected")
    delay_ms: int | None = Field(
        default=None, ge=1, le=60_000, description=f"Only for {', '.join(DEFAULT_DELAYS_MS)}"
    )
    duration_seconds: float | None = Field(
        default=None, gt=0, le=3_600, description="Recover by itself after this long"
    )

    @model_validator(mode="after")
    def check_delay(self) -> Self:
        if self.mode in DEFAULT_DELAYS_MS:
            self.delay_ms = self.delay_ms or DEFAULT_DELAYS_MS[self.mode]
        elif self.delay_ms is not None:
            raise ValueError(f"{self.mode} does not use delay_ms")
        return self

    @property
    def delay_seconds(self) -> float:
        return (self.delay_ms or 0) / 1000


class Faults:
    """Remembers which fault is on."""

    def __init__(self) -> None:
        self._fault: Fault | None = None
        self._ends_at = 0.0

    def turn_on(self, fault: Fault) -> None:
        """Replaces any fault that is already on."""
        self._fault = fault
        self._ends_at = time.monotonic() + (fault.duration_seconds or float("inf"))

    def turn_off(self) -> None:
        self._fault = None

    def current(self) -> Fault | None:
        if self._fault is not None and time.monotonic() >= self._ends_at:
            self._fault = None
        return self._fault

    def for_charge(self, settings: Settings, request_key: str) -> Fault | None:
        """The fault this charge should suffer. The same keys are always the ones affected."""
        fault = self.current()
        if fault and number_from_key("fault", settings, request_key) < fault.percentage:
            return fault
        return None
