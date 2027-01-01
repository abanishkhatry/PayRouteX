import asyncio
import logging
from collections.abc import Awaitable

from redis.exceptions import RedisError

logger = logging.getLogger(__name__)

# The longest a payment waits for Redis, each time.
REDIS_TIMEOUT_SECONDS = 0.2


async def or_none[T](command: Awaitable[T], purpose: str) -> T | None:
    """Run a Redis command that payments can do without. None if Redis is down or slow."""
    try:
        async with asyncio.timeout(REDIS_TIMEOUT_SECONDS):
            return await command
    except (RedisError, OSError, TimeoutError) as error:
        # Only the type is logged: driver messages can contain connection details.
        logger.warning(
            "Redis is unavailable", extra={"purpose": purpose, "error_type": type(error).__name__}
        )
        return None
