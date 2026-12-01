"""PostgreSQL access for CityFlow. The schema lives in schema.sql next to this file."""

from __future__ import annotations

from pathlib import Path

import psycopg

from cityflow.config import get_settings

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def connect(dsn: str | None = None) -> psycopg.Connection:
    """Open a connection to `dsn`, or to `get_settings().postgres_dsn` when `dsn` is None."""
    return psycopg.connect(dsn or get_settings().postgres_dsn)
