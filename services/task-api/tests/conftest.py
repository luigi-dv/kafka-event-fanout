import pytest

from fanout_common.migrate import apply_migrations
from task_api import MIGRATIONS_DIR


@pytest.fixture
def tasks_db(database) -> str:
    """A fresh database with the task-api migrations applied."""
    apply_migrations(database, MIGRATIONS_DIR)
    return database
