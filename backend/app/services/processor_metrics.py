"""How each processor has been doing lately, kept in Redis.

These numbers only help to choose a processor. They are never the reason a payment succeeds or
fails, so if Redis is down or slow, we write a warning and carry on without them.

Two keys per processor:
- "<prefix>:<id>:results" is a list of the latest results, newest first.
- "<prefix>:<id>:active" holds the attempts in progress, with the time each one started.
"""

import asyncio
import json
import logging
import math
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.processors.adapter import TIMED_OUT, ChargeOutcome, ChargeResult

logger = logging.getLogger(__name__)

MAX_RESULTS = 100
# Without an age limit, a processor that had a bad moment and then got no more payments would
# look bad forever.
MAX_AGE_SECONDS = 5 * 60
# An attempt whose backend crashed is never marked as finished, so it stops counting after this.
# Calls take a few seconds at most.
MAX_ACTIVE_SECONDS = 30
# The longest a payment waits for Redis, each time.
REDIS_TIMEOUT_SECONDS = 0.2

# A decline is the bank's answer. The processor did its job.
_WORKED = {ChargeOutcome.APPROVED, ChargeOutcome.DECLINED}


@dataclass(frozen=True)
class RecentResult:
    at: float
    outcome: ChargeOutcome
    reason: str | None
    latency_ms: int


@dataclass(frozen=True)
class ProcessorStats:
    """Rates are from 0 to 1. None means there is nothing to work it out from."""

    requests: int
    in_progress: int
    # How often the processor did its job, whatever the bank's answer was.
    success_rate: float | None
    timeout_rate: float | None
    # Of the requests where it did its job, how many the bank approved.
    approval_rate: float | None
    # Also only from those requests: failing to connect is quick, but it is not good.
    p50_latency_ms: int | None
    p95_latency_ms: int | None


def summarize(results: Sequence[RecentResult], in_progress: int) -> ProcessorStats:
    worked = [result for result in results if result.outcome in _WORKED]
    latencies = sorted(result.latency_ms for result in worked)
    return ProcessorStats(
        requests=len(results),
        in_progress=in_progress,
        success_rate=_share(len(worked), len(results)),
        timeout_rate=_share(sum(result.reason == TIMED_OUT for result in results), len(results)),
        approval_rate=_share(
            sum(result.outcome is ChargeOutcome.APPROVED for result in worked), len(worked)
        ),
        p50_latency_ms=_percentile(latencies, 50),
        p95_latency_ms=_percentile(latencies, 95),
    )


def _share(part: int, whole: int) -> float | None:
    return part / whole if whole else None


def _percentile(ordered: Sequence[int], percent: int) -> int | None:
    """The smallest value that at least this percentage of the values do not exceed."""
    if not ordered:
        return None
    return ordered[math.ceil(len(ordered) * percent / 100) - 1]


class ProcessorMetrics:
    def __init__(
        self, redis: Redis, *, prefix: str = "processor", clock: Callable[[], float] = time.time
    ) -> None:
        self._redis = redis
        self._prefix = prefix
        self._clock = clock

    async def started(self, processor_id: str, attempt_id: UUID) -> None:
        active = self._active_key(processor_id)
        pipeline = self._redis.pipeline()
        pipeline.zadd(active, {str(attempt_id): self._clock()})
        pipeline.expire(active, MAX_ACTIVE_SECONDS)
        await self._run(pipeline)

    async def finished(self, processor_id: str, attempt_id: UUID, result: ChargeResult) -> None:
        results = self._results_key(processor_id)
        entry = {
            "at": self._clock(),
            "outcome": result.outcome,
            "reason": result.reason,
            "latency_ms": result.latency_ms,
        }
        pipeline = self._redis.pipeline()
        pipeline.zrem(self._active_key(processor_id), str(attempt_id))
        pipeline.lpush(results, json.dumps(entry))
        pipeline.ltrim(results, 0, MAX_RESULTS - 1)
        pipeline.expire(results, MAX_AGE_SECONDS)
        await self._run(pipeline)

    async def read(self, processor_ids: Sequence[str]) -> dict[str, ProcessorStats] | None:
        """None if Redis cannot be reached."""
        now = self._clock()
        pipeline = self._redis.pipeline()
        for processor_id in processor_ids:
            pipeline.lrange(self._results_key(processor_id), 0, -1)
            pipeline.zcount(self._active_key(processor_id), now - MAX_ACTIVE_SECONDS, "+inf")
        replies = await self._run(pipeline)
        if replies is None:
            return None
        stats = {}
        for index, processor_id in enumerate(processor_ids):
            entries, in_progress = replies[2 * index : 2 * index + 2]
            results = [_parse(entry) for entry in entries]
            recent = [result for result in results if result.at > now - MAX_AGE_SECONDS]
            stats[processor_id] = summarize(recent, in_progress)
        return stats

    async def _run(self, pipeline: Any) -> list[Any] | None:
        try:
            async with asyncio.timeout(REDIS_TIMEOUT_SECONDS):
                replies: list[Any] = await pipeline.execute()
                return replies
        except (RedisError, OSError, TimeoutError) as error:
            # Only the type is logged: driver messages can contain connection details.
            logger.warning(
                "Processor metrics are unavailable", extra={"error_type": type(error).__name__}
            )
            return None

    def _results_key(self, processor_id: str) -> str:
        return f"{self._prefix}:{processor_id}:results"

    def _active_key(self, processor_id: str) -> str:
        return f"{self._prefix}:{processor_id}:active"


def _parse(entry: bytes) -> RecentResult:
    values = json.loads(entry)
    return RecentResult(
        at=values["at"],
        outcome=ChargeOutcome(values["outcome"]),
        reason=values["reason"],
        latency_ms=values["latency_ms"],
    )
