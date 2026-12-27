import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, inspect

from app.core.config import get_settings

pytestmark = pytest.mark.integration


def test_uses_the_test_database(database_engine: Engine) -> None:
    assert database_engine.url.database == "payroutex_test"
    assert str(get_settings().database_url).endswith("/payroutex_test")


def test_migrations_can_be_undone_and_reapplied(
    alembic_config: Config, database_engine: Engine
) -> None:
    command.downgrade(alembic_config, "base")
    assert inspect(database_engine).get_table_names() == ["alembic_version"]
    command.upgrade(alembic_config, "head")
    assert "products" in inspect(database_engine).get_table_names()


def test_models_match_migrations(alembic_config: Config) -> None:
    """Fails if someone changes a model and forgets the migration."""
    command.check(alembic_config)
