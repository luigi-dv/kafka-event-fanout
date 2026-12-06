import psycopg
import pytest

from task_api.seed import seed

pytestmark = pytest.mark.integration


def rows(dsn: str, sql: str):
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql).fetchall()


def test_seed_creates_users_and_tasks(tasks_db):
    result = seed(tasks_db, users=3, tasks_per_user=4)

    assert (result.users, result.tasks) == (3, 12)
    assert rows(tasks_db, "SELECT count(*) FROM users") == [(3,)]
    assert rows(tasks_db, "SELECT count(*) FROM tasks") == [(12,)]
    # every user got the same number of tasks
    assert {c for (c,) in rows(tasks_db, "SELECT count(*) FROM tasks GROUP BY user_id")} == {4}


def test_seed_marks_some_tasks_completed_and_returns_an_open_one(tasks_db):
    result = seed(tasks_db, users=5, tasks_per_user=8)

    assert 0 < result.completed < result.tasks
    assert rows(tasks_db, "SELECT count(*) FROM tasks WHERE status = 'completed'") == [(result.completed,)]
    assert rows(tasks_db, f"SELECT status FROM tasks WHERE id = '{result.first_open_task_id}'") == [("open",)]


def test_seed_does_not_create_outbox_rows(tasks_db):
    seed(tasks_db)
    assert rows(tasks_db, "SELECT count(*) FROM outbox_events") == [(0,)]


def test_seed_resets_previous_data_and_is_repeatable(tasks_db):
    seed(tasks_db, users=2, tasks_per_user=3)
    first = rows(tasks_db, "SELECT title FROM tasks ORDER BY title")
    with psycopg.connect(tasks_db) as conn:
        conn.execute("INSERT INTO outbox_events (event_id, key, payload, headers) VALUES (gen_random_uuid(), 'k', 'p', '{}')")

    seed(tasks_db, users=2, tasks_per_user=3)

    assert rows(tasks_db, "SELECT count(*) FROM tasks") == [(6,)]
    assert rows(tasks_db, "SELECT count(*) FROM outbox_events") == [(0,)]
    assert rows(tasks_db, "SELECT title FROM tasks ORDER BY title") == first  # same Faker seed
