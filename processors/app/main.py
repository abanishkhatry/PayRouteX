import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app import admin, health, payments
from app.config import Settings
from app.faults import Faults
from app.ledger import Ledger


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    app.state.ledger = await Ledger.open(settings.ledger_path)
    # Charges being worked on right now, by request key.
    app.state.in_progress = {}
    try:
        yield
    finally:
        # A caller may have given up, but its charge still gets recorded before we close.
        await asyncio.gather(*app.state.in_progress.values(), return_exceptions=True)
        await app.state.ledger.close()


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    app = FastAPI(title=settings.name, version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.faults = Faults()
    app.include_router(health.router)
    app.include_router(payments.router)
    app.include_router(admin.router)
    return app
