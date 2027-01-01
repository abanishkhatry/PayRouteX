"""One circuit breaker per processor, which stops payments to it while it keeps failing.

- CLOSED is normal. Enough failures within the window open it.
- OPEN lets no payments through, until a pause has passed.
- HALF_OPEN lets a few payments through as tests. If they all work it closes, and if one fails it
  opens again.

The breakers are in Redis, so every backend shares them. Each decision is a script, which Redis
runs without letting anything else in between. Otherwise, 100 payments arriving together could all
be told that there is a free test place.

A breaker only saves time and avoids trouble. It is not what prevents double charges, so if Redis
is unavailable every breaker counts as closed.

Keys per processor:
- "<prefix>:<id>" holds when it opened, and how many tests have worked. Missing means CLOSED.
- "<prefix>:<id>:worked" and "<prefix>:<id>:failed" hold the attempts within the window.
- "<prefix>:<id>:tests" holds the tests in progress, with the time each one started.
"""

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

from app.core.redis import or_none
from app.domain.failures import FailureCategory, categorize_failure
from app.processors.adapter import OVERLOADED, ChargeResult

logger = logging.getLogger(__name__)

# A test whose backend crashed never finishes, so its place is freed after this.
# Calls take a few seconds at most.
MAX_TEST_SECONDS = 30


class BreakerState(StrEnum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class BreakerRules:
    """Starting points, not proven best values."""

    window_seconds: float = 30
    # It opens when at least this many failed within the window, and at least this share did.
    min_failures: int = 5
    failure_rate: float = 0.5
    open_seconds: float = 30
    # How many tests must work before it closes, and how many are let through for that.
    test_payments: int = 3


def says_working(result: ChargeResult) -> bool | None:
    """What a result says about the processor. None means nothing: it is full, not broken.

    A decline or a permanent refusal is a proper answer, so it was working.
    """
    if result.reason == OVERLOADED:
        return None
    category = categorize_failure(result.outcome, result.reason)
    return category in (None, FailureCategory.PERMANENT)


# KEYS: breaker, tests. ARGV: now, attempt, open seconds, test payments, max test seconds.
# Returns whether the payment may go through.
_ACQUIRE = """
local opened_at = redis.call('HGET', KEYS[1], 'opened_at')
if not opened_at then return 1 end
local now = tonumber(ARGV[1])
if now < tonumber(opened_at) + tonumber(ARGV[3]) then return 0 end
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now - tonumber(ARGV[5]))
local worked = tonumber(redis.call('HGET', KEYS[1], 'tests_worked') or 0)
if worked + redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[4]) then return 0 end
redis.call('ZADD', KEYS[2], ARGV[1], ARGV[2])
return 1
"""

# KEYS: breaker, tests, worked, failed. ARGV: now, attempt, 'worked', 'failed' or 'neither',
# window seconds, min failures, failure rate, test payments.
# Returns the new state if it changed.
_RECORD = """
local was_test = redis.call('ZREM', KEYS[2], ARGV[2]) == 1
if ARGV[3] == 'neither' then return false end
local failed = ARGV[3] == 'failed'
if redis.call('HEXISTS', KEYS[1], 'opened_at') == 1 then
    -- Started before it opened, so it says nothing about now.
    if not was_test then return false end
    if failed then
        redis.call('DEL', KEYS[1], KEYS[2])
        redis.call('HSET', KEYS[1], 'opened_at', ARGV[1])
        return 'OPEN'
    end
    if redis.call('HINCRBY', KEYS[1], 'tests_worked', 1) >= tonumber(ARGV[7]) then
        redis.call('DEL', KEYS[1], KEYS[2])
        return 'CLOSED'
    end
    return false
end
local results = failed and KEYS[4] or KEYS[3]
redis.call('ZADD', results, ARGV[1], ARGV[2])
redis.call('EXPIRE', results, math.ceil(tonumber(ARGV[4])))
local too_old = tonumber(ARGV[1]) - tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', too_old)
redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', too_old)
local failures = redis.call('ZCARD', KEYS[4])
local total = failures + redis.call('ZCARD', KEYS[3])
if failed and failures >= tonumber(ARGV[5]) and failures / total >= tonumber(ARGV[6]) then
    redis.call('DEL', KEYS[3], KEYS[4])
    redis.call('HSET', KEYS[1], 'opened_at', ARGV[1])
    return 'OPEN'
end
return false
"""


class CircuitBreakers:
    def __init__(
        self,
        redis: Redis,
        rules: BreakerRules | None = None,
        *,
        prefix: str = "breaker",
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._redis = redis
        self._rules = rules or BreakerRules()
        self._prefix = prefix
        self._clock = clock
        self._acquire = redis.register_script(_ACQUIRE)
        self._record = redis.register_script(_RECORD)

    async def states(self, processor_ids: Sequence[str]) -> dict[str, BreakerState] | None:
        """None if Redis cannot be reached. Does not take a test place."""
        now = self._clock()
        pipeline = self._redis.pipeline()
        for processor_id in processor_ids:
            pipeline.hget(self._key(processor_id), "opened_at")
        replies: list[bytes | None] | None = await or_none(pipeline.execute(), "circuit breakers")
        if replies is None:
            return None
        return {
            processor_id: self._state(opened_at, now)
            for processor_id, opened_at in zip(processor_ids, replies, strict=True)
        }

    def _state(self, opened_at: bytes | None, now: float) -> BreakerState:
        if opened_at is None:
            return BreakerState.CLOSED
        if now < float(opened_at) + self._rules.open_seconds:
            return BreakerState.OPEN
        return BreakerState.HALF_OPEN

    async def acquire(self, processor_id: str, attempt_id: UUID) -> bool:
        """Whether this attempt may go to the processor. In HALF_OPEN, this takes a test place."""
        key = self._key(processor_id)
        allowed: Any = await or_none(
            self._acquire(
                keys=[key, f"{key}:tests"],
                args=[
                    self._clock(),
                    str(attempt_id),
                    self._rules.open_seconds,
                    self._rules.test_payments,
                    MAX_TEST_SECONDS,
                ],
            ),
            "circuit breakers",
        )
        return allowed is None or bool(allowed)

    async def release(self, processor_id: str, attempt_id: UUID) -> None:
        """Give back a test place that will not be used."""
        tests = f"{self._key(processor_id)}:tests"
        await or_none(self._redis.zrem(tests, str(attempt_id)), "circuit breakers")

    async def record(self, processor_id: str, attempt_id: UUID, result: ChargeResult) -> None:
        key = self._key(processor_id)
        working = says_working(result)
        changed: Any = await or_none(
            self._record(
                keys=[key, f"{key}:tests", f"{key}:worked", f"{key}:failed"],
                args=[
                    self._clock(),
                    str(attempt_id),
                    "neither" if working is None else "worked" if working else "failed",
                    self._rules.window_seconds,
                    self._rules.min_failures,
                    self._rules.failure_rate,
                    self._rules.test_payments,
                ],
            ),
            "circuit breakers",
        )
        if changed is not None:
            logger.warning(
                "Circuit breaker changed",
                extra={"processor_id": processor_id, "state": changed.decode()},
            )

    def _key(self, processor_id: str) -> str:
        return f"{self._prefix}:{processor_id}"
