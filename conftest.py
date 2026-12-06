"""Shared fixtures. Integration tests use one Postgres container per test session (D40)
and a fresh empty database per test, so they cannot see each other's data."""

import uuid

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from testcontainers.community.postgres import PostgresContainer


@pytest.fixture(scope="session")
def postgres_admin_dsn():
    with PostgresContainer("postgres:17-alpine", driver=None) as pg:
        yield pg.get_connection_url()


@pytest.fixture
def database(postgres_admin_dsn) -> str:
    """DSN of a new, empty database."""
    name = f"test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(postgres_admin_dsn, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    return make_conninfo(postgres_admin_dsn, dbname=name)
