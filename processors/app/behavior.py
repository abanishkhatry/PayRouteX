"""How a processor behaves: how fast it is and which charges it approves. All simulated.

Nothing here is random. Each choice is calculated from the request key, so different keys give a
realistic mix, while repeating a test with the same keys gives the same results.
"""

import hashlib

from app.config import Settings
from app.ledger import Outcome

HOME_COUNTRY = "US"


def _number_from_key(purpose: str, settings: Settings, request_key: str) -> int:
    """A number from 0 to 99 that looks random but is always the same for the same key."""
    text = f"{purpose}:{settings.id}:{request_key}"
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8]) % 100


def decide(settings: Settings, request_key: str, issuer_country: str) -> Outcome:
    rate = (
        settings.approval_rate_domestic
        if issuer_country == HOME_COUNTRY
        else settings.approval_rate_international
    )
    approved = _number_from_key("approval", settings, request_key) < rate
    return Outcome.APPROVED if approved else Outcome.DECLINED


def latency_seconds(settings: Settings, request_key: str, others_in_progress: int) -> float:
    """The usual time, give or take 20%, and up to twice as long when the processor is full."""
    variation = 0.8 + 0.4 * _number_from_key("latency", settings, request_key) / 99
    load = 1 + others_in_progress / settings.max_concurrency
    return settings.base_latency_ms / 1000 * variation * load
