# File responsible for setting up how the backend talks to Postgres.
# Uses SQLAlchemy, a library that lets us work with database tables as Python Classes.

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.core.config import Settings


# Every future table inherits Base. Base keeps a list of all these classes in metadata.
# Alembic compares that list with the real database to work out what needs to change.
class Base(DeclarativeBase):
    # Explicit constraint names keep Alembic migrations stable and reversible.
    metadata = MetaData(
        # Database rules for naming convention, so the format is uniform.
        naming_convention={
            "ix": "ix_%(column_0_label)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "pk": "pk_%(table_name)s",
        }
    )


# Manages the connections to Postgres DB. The engine looks after a pool of connections.
# Opening a connection is slow, so requests borrow one from the pool and return it
# when they're done.
def create_engine(settings: Settings) -> AsyncEngine:
    return create_async_engine(
        str(settings.database_url),
        # how many connections are kept for reuse
        pool_size=settings.database_pool_size,
        # how many extra can be openned when its busy
        max_overflow=settings.database_max_overflow,
        # how long a request waits for a free connection before giving up an error
        pool_timeout=settings.database_pool_timeout_seconds,
        # checks if connection still works before using it
        pool_pre_ping=True,
    )


# A session is one request's conversation with Postgres. It borrows a connection from the pool
# at its first query, and leaving the "async with" block gives it back, even after an error.
# Nothing is saved unless the endpoint commits.
async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    async with request.app.state.sessions() as session:
        yield session


# An endpoint that declares "session: SessionDep" is handed a session by FastAPI.
SessionDep = Annotated[AsyncSession, Depends(get_session)]
