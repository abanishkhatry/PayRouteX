"""Gives the integration tests their own database, so they never touch your local data."""

from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine, make_url, text

from app.core.config import get_settings

TEST_DATABASE = "payroutex_test"


@pytest.fixture(scope="session")
def alembic_config() -> Config:
    return Config(Path(__file__).parents[2] / "alembic.ini")


@pytest.fixture(scope="session", autouse=True)
def database_engine(alembic_config: Config) -> Iterator[Engine]:
    """Recreate the test database, point the app's settings at it and apply every migration."""
    main_url = make_url(str(get_settings().database_url))
    test_url = main_url.set(database=TEST_DATABASE)

    # CREATE and DROP DATABASE cannot run inside a transaction, hence AUTOCOMMIT.
    main_engine = create_engine(main_url, isolation_level="AUTOCOMMIT")
    with main_engine.connect() as connection:
        connection.execute(text(f"DROP DATABASE IF EXISTS {TEST_DATABASE} WITH (FORCE)"))
        connection.execute(text(f"CREATE DATABASE {TEST_DATABASE}"))
    main_engine.dispose()

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DATABASE_URL", test_url.render_as_string(hide_password=False))
        get_settings.cache_clear()
        command.upgrade(alembic_config, "head")
        engine = create_engine(test_url)
        yield engine
        engine.dispose()
    get_settings.cache_clear()
