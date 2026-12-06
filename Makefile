# Developer shortcuts. Grows in M10 (demo targets).
TASKS_DB_URL ?= postgresql://tasks_svc:tasks_svc@localhost:5432/tasks_db

.PHONY: up down migrate seed test test-integration

up:
	docker compose up -d

down:
	docker compose down

migrate:
	uv run python -m fanout_common.migrate --dsn "$(TASKS_DB_URL)" --dir services/task-api/migrations

seed:
	uv run python -m task_api.seed --dsn "$(TASKS_DB_URL)"

test:
	uv run pytest -q -m "not integration"

test-integration:
	uv run pytest -q -m integration
