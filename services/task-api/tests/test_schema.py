import uuid

import psycopg
import pytest
from psycopg import errors

pytestmark = pytest.mark.integration


def new_user(conn) -> uuid.UUID:
    uid = uuid.uuid4()
    conn.execute("INSERT INTO users (id, name, email) VALUES (%s, 'A', %s)", (uid, f"{uid}@x.test"))
    return uid


def insert_task(conn, user_id, *, status="open", completed_at=None, title="t"):
    conn.execute(
        "INSERT INTO tasks (id, user_id, title, status, completed_at) VALUES (%s, %s, %s, %s, %s)",
        (uuid.uuid4(), user_id, title, status, completed_at),
    )


def test_tables_exist(tasks_db):
    with psycopg.connect(tasks_db) as conn:
        names = {r[0] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname='public'")}
    assert {"users", "tasks", "outbox_events", "schema_migrations"} <= names


def test_new_task_defaults_to_open(tasks_db):
    with psycopg.connect(tasks_db) as conn:
        insert_task(conn, new_user(conn))
        status, completed_at = conn.execute("SELECT status, completed_at FROM tasks").fetchone()
    assert (status, completed_at) == ("open", None)


@pytest.mark.parametrize(
    "status, completed_at",
    [("completed", None), ("open", "2026-12-06T10:00:00Z"), ("archived", None)],
)
def test_status_and_completed_at_must_agree(tasks_db, status, completed_at):
    with psycopg.connect(tasks_db) as conn:
        user = new_user(conn)
        with pytest.raises(errors.CheckViolation):
            insert_task(conn, user, status=status, completed_at=completed_at)


def test_empty_title_is_rejected(tasks_db):
    with psycopg.connect(tasks_db) as conn:
        user = new_user(conn)
        with pytest.raises(errors.CheckViolation):
            insert_task(conn, user, title="")


def test_task_needs_an_existing_user(tasks_db):
    with psycopg.connect(tasks_db) as conn:
        with pytest.raises(errors.ForeignKeyViolation):
            insert_task(conn, uuid.uuid4())


def insert_outbox(conn, event_id=None, **extra):
    columns = {"event_id": event_id or uuid.uuid4(), "key": "t-1", "payload": "{}", "headers": "{}"}
    columns.update(extra)
    names = ", ".join(columns)
    marks = ", ".join(["%s"] * len(columns))
    conn.execute(f"INSERT INTO outbox_events ({names}) VALUES ({marks})", list(columns.values()))


def test_outbox_row_starts_unpublished(tasks_db):
    with psycopg.connect(tasks_db) as conn:
        insert_outbox(conn)
        row = conn.execute(
            "SELECT force_duplicate, partition, kafka_offset, published_at FROM outbox_events"
        ).fetchone()
    assert row == (False, None, None, None)


def test_outbox_event_id_is_unique(tasks_db):
    event_id = uuid.uuid4()
    with psycopg.connect(tasks_db) as conn:
        insert_outbox(conn, event_id)
        with pytest.raises(errors.UniqueViolation):
            insert_outbox(conn, event_id)


def test_outbox_payload_keeps_exact_bytes(tasks_db):
    payload = '{"b":1,  "a":2}\n'  # jsonb would reorder keys and drop the spacing (D49)
    with psycopg.connect(tasks_db) as conn:
        insert_outbox(conn, payload=payload)
        (stored,) = conn.execute("SELECT payload FROM outbox_events").fetchone()
    assert stored == payload


@pytest.mark.parametrize(
    "columns",
    [
        {"partition": 0},  # published_at missing
        {"published_at": "2026-12-06T10:00:00Z"},  # partition and offset missing
        {"partition": 0, "published_at": "2026-12-06T10:00:00Z"},  # offset missing
    ],
)
def test_outbox_publish_columns_are_all_or_nothing(tasks_db, columns):
    with psycopg.connect(tasks_db) as conn:
        with pytest.raises(errors.CheckViolation):
            insert_outbox(conn, **columns)


def test_outbox_fully_published_row_is_accepted(tasks_db):
    with psycopg.connect(tasks_db) as conn:
        insert_outbox(conn, partition=2, kafka_offset=41, published_at="2026-12-06T10:00:00Z")
