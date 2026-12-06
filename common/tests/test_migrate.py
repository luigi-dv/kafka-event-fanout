from pathlib import Path

import psycopg
import pytest

from fanout_common.migrate import MigrationError, apply_migrations, discover


def write(directory: Path, name: str, sql: str) -> None:
    (directory / name).write_text(sql)


# --- unit: file discovery, no database ------------------------------------------------------


def test_discover_returns_files_in_version_order(tmp_path):
    for name in ("0002_b.sql", "0001_a.sql", "0010_c.sql"):
        write(tmp_path, name, "SELECT 1;")
    assert [f.name for f in discover(tmp_path)] == ["0001_a.sql", "0002_b.sql", "0010_c.sql"]


@pytest.mark.parametrize("bad", ["1_a.sql", "0001-a.sql", "0001_A.sql", "init.sql", "0001_.sql"])
def test_discover_rejects_bad_names(tmp_path, bad):
    write(tmp_path, bad, "SELECT 1;")
    with pytest.raises(MigrationError, match="bad migration filename"):
        discover(tmp_path)


def test_discover_rejects_duplicate_versions(tmp_path):
    write(tmp_path, "0001_a.sql", "SELECT 1;")
    write(tmp_path, "0001_b.sql", "SELECT 1;")
    with pytest.raises(MigrationError, match="duplicate version 0001"):
        discover(tmp_path)


# --- integration ----------------------------------------------------------------------------


def tables(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
        return {r[0] for r in rows}


@pytest.mark.integration
def test_applies_in_order_and_records_versions(tmp_path, database):
    write(tmp_path, "0001_create_a.sql", "CREATE TABLE a (id int);")
    write(tmp_path, "0002_create_b.sql", "CREATE TABLE b (a_id int); INSERT INTO b VALUES (1);")

    assert apply_migrations(database, tmp_path) == ["0001_create_a.sql", "0002_create_b.sql"]

    assert {"a", "b", "schema_migrations"} <= tables(database)
    with psycopg.connect(database) as conn:
        versions = [r[0] for r in conn.execute("SELECT version FROM schema_migrations ORDER BY version")]
    assert versions == ["0001_create_a.sql", "0002_create_b.sql"]


@pytest.mark.integration
def test_second_run_applies_nothing_and_new_files_are_picked_up(tmp_path, database):
    write(tmp_path, "0001_create_a.sql", "CREATE TABLE a (id int);")
    apply_migrations(database, tmp_path)
    assert apply_migrations(database, tmp_path) == []

    write(tmp_path, "0002_create_b.sql", "CREATE TABLE b (id int);")
    assert apply_migrations(database, tmp_path) == ["0002_create_b.sql"]


@pytest.mark.integration
def test_failing_file_rolls_back_entirely_and_is_not_recorded(tmp_path, database):
    write(tmp_path, "0001_ok.sql", "CREATE TABLE a (id int);")
    write(tmp_path, "0002_broken.sql", "CREATE TABLE b (id int); SELECT * FROM missing_table;")

    with pytest.raises(MigrationError, match="0002_broken.sql failed"):
        apply_migrations(database, tmp_path)

    assert "a" in tables(database)  # earlier file stays applied
    assert "b" not in tables(database)  # the broken file left nothing behind
    with psycopg.connect(database) as conn:
        versions = [r[0] for r in conn.execute("SELECT version FROM schema_migrations")]
    assert versions == ["0001_ok.sql"]

    # once the file is fixed, the next run applies it
    write(tmp_path, "0002_broken.sql", "CREATE TABLE b (id int);")
    assert apply_migrations(database, tmp_path) == ["0002_broken.sql"]
