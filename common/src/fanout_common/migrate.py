"""Forward-only SQL migration runner (D41).

Files are named `NNNN_name.sql` and applied in order, one transaction per file. Applied
versions are recorded in `schema_migrations`. A session advisory lock stops two runners
(for example two replicas starting together) from applying the same file twice.

    python -m fanout_common.migrate --dsn postgresql://... --dir services/task-api/migrations
"""

from __future__ import annotations

import argparse
import os
import re
from pathlib import Path

import psycopg

_FILENAME = re.compile(r"^(\d{4})_[a-z0-9_]+\.sql$")
_LOCK_KEY = 7_274_001  # arbitrary, shared by every runner


class MigrationError(RuntimeError):
    pass


def discover(directory: Path) -> list[Path]:
    """Migration files in order. Rejects bad names and duplicate version numbers."""
    files = sorted(directory.glob("*.sql"))
    seen: dict[str, str] = {}
    for f in files:
        match = _FILENAME.match(f.name)
        if match is None:
            raise MigrationError(f"bad migration filename {f.name!r}, expected NNNN_name.sql")
        version = match.group(1)
        if version in seen:
            raise MigrationError(f"duplicate version {version}: {seen[version]} and {f.name}")
        seen[version] = f.name
    return files


def apply_migrations(dsn: str, directory: Path) -> list[str]:
    """Apply pending migrations. Returns the filenames applied by this call."""
    files = discover(directory)
    applied_now: list[str] = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (_LOCK_KEY,))
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " version text PRIMARY KEY,"
                " applied_at timestamptz NOT NULL DEFAULT now())"
            )
            done = {row[0] for row in conn.execute("SELECT version FROM schema_migrations")}
            for f in files:
                if f.name in done:
                    continue
                try:
                    with conn.transaction():
                        conn.execute(f.read_text())  # no params, so multiple statements are fine
                        conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (f.name,))
                except psycopg.Error as exc:
                    raise MigrationError(f"{f.name} failed: {exc}") from exc
                applied_now.append(f.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_KEY,))
    return applied_now


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dsn", default=os.environ.get("DATABASE_URL"), help="or set DATABASE_URL")
    parser.add_argument("--dir", required=True, type=Path)
    args = parser.parse_args()
    if not args.dsn:
        parser.error("--dsn or DATABASE_URL is required")
    applied = apply_migrations(args.dsn, args.dir)
    print(f"applied: {', '.join(applied)}" if applied else "nothing to apply")


if __name__ == "__main__":
    main()
