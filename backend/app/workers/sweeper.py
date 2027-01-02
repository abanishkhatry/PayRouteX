"""The program that looks for forgotten work: python -m app.workers.sweeper"""

import asyncio

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.services.recovery import RecoveryRules, sweep
from app.startup import open_resources
from app.workers.loop import repeat, stop_on_signal


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    rules = RecoveryRules(
        grace_seconds=settings.recovery_grace_seconds,
        late_charge_limit_seconds=settings.late_charge_limit_seconds,
    )
    async with open_resources(settings, "sweeper") as resources:

        async def search() -> bool:
            return await sweep(resources.sessions, resources.tools, rules)

        await repeat(search, pause_seconds=settings.sweep_seconds, stop=stop_on_signal())


if __name__ == "__main__":
    asyncio.run(main())
