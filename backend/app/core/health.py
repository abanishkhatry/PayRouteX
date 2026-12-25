# Answers : Can the backend reach Postgres, Redis and RabbitMQ right now.
import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping

import aio_pika
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

HealthCheck = Callable[[], Awaitable[None]]
"""Returns if the dependency is usable and raises if it is not."""

logger = logging.getLogger(__name__)


def postgres_check(engine: AsyncEngine) -> HealthCheck:
    async def check() -> None:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    return check


def redis_check(client: Redis) -> HealthCheck:
    async def check() -> None:
        await client.ping()

    return check


def rabbitmq_check(url: str) -> HealthCheck:
    async def check() -> None:
        connection = await aio_pika.connect(url)
        await connection.close()

    return check


async def run_checks(checks: Mapping[str, HealthCheck], timeout_seconds: float) -> dict[str, bool]:
    async def run(name: str, check: HealthCheck) -> bool:
        try:
            async with asyncio.timeout(timeout_seconds):
                await check()
        except Exception as exc:
            # Only the type is logged: driver messages can contain connection details.
            logger.warning(
                "dependency check failed",
                extra={"dependency": name, "error_type": type(exc).__name__},
            )
            return False
        return True

    results = await asyncio.gather(*(run(name, check) for name, check in checks.items()))
    return dict(zip(checks, results, strict=True))
