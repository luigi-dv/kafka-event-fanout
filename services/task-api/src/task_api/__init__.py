from pathlib import Path

# services/task-api/src/task_api/__init__.py -> services/task-api/migrations
MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"
