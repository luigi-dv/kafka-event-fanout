"""Seed tasks_db with fake users and tasks (like Laravel's `migrate:fresh --seed`).

Destructive: truncates outbox_events, tasks and users first.

    python -m task_api.seed --dsn postgresql://... [--users 5] [--tasks-per-user 8] [--seed 42]

Faker is seeded, so names and titles repeat across runs. Ids are fresh UUIDv7s each time.
About 20% of tasks are seeded as already completed (history, so no outbox rows), which
lets the 409 path be demoed.
"""

from __future__ import annotations

import argparse
import os
import random
from dataclasses import dataclass
from uuid import UUID

import psycopg
import uuid_utils.compat as uuid_compat
from faker import Faker

COMPLETED_RATIO = 0.2


@dataclass(frozen=True)
class SeedResult:
    users: int
    tasks: int
    completed: int
    first_open_task_id: UUID | None


def seed(dsn: str, *, users: int = 5, tasks_per_user: int = 8, seed: int = 42) -> SeedResult:
    fake = Faker()
    fake.seed_instance(seed)
    rng = random.Random(seed)

    user_rows = [(uuid_compat.uuid7(), fake.name(), fake.unique.email()) for _ in range(users)]
    task_rows = []
    for user_id, _, _ in user_rows:
        for _ in range(tasks_per_user):
            done = rng.random() < COMPLETED_RATIO
            title = fake.sentence(nb_words=4).rstrip(".")
            task_rows.append((uuid_compat.uuid7(), user_id, title, "completed" if done else "open", done))

    with psycopg.connect(dsn) as conn:
        conn.execute("TRUNCATE outbox_events, tasks, users")
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO users (id, name, email) VALUES (%s, %s, %s)", user_rows)
            cur.executemany(
                "INSERT INTO tasks (id, user_id, title, status, completed_at)"
                " VALUES (%s, %s, %s, %s, CASE WHEN %s THEN now() END)",
                task_rows,
            )

    first_open = next((row[0] for row in task_rows if row[3] == "open"), None)
    return SeedResult(
        users=len(user_rows),
        tasks=len(task_rows),
        completed=sum(1 for row in task_rows if row[4]),
        first_open_task_id=first_open,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn", default=os.environ.get("DATABASE_URL"), help="or set DATABASE_URL")
    parser.add_argument("--users", type=int, default=5)
    parser.add_argument("--tasks-per-user", type=int, default=8)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if not args.dsn:
        parser.error("--dsn or DATABASE_URL is required")
    r = seed(args.dsn, users=args.users, tasks_per_user=args.tasks_per_user, seed=args.seed)
    print(f"seeded {r.users} users, {r.tasks} tasks ({r.completed} already completed)")
    if r.first_open_task_id:
        print(f"first open task: {r.first_open_task_id}")


if __name__ == "__main__":
    main()
