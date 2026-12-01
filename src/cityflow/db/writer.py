"""Idempotent writes to PostgreSQL: INSERT ... ON CONFLICT DO UPDATE."""

from __future__ import annotations

import re

import psycopg
from psycopg import sql

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check(table: str, columns: list[str], key_cols: list[str]) -> None:
    for name in [table, *columns, *key_cols]:
        if not isinstance(name, str) or not _IDENTIFIER.match(name):
            raise ValueError(f"bad SQL identifier: {name!r}")
    if not columns:
        raise ValueError("columns must not be empty")
    if not key_cols:
        raise ValueError("key_cols must not be empty")
    missing = [k for k in key_cols if k not in columns]
    if missing:
        raise ValueError(f"key columns not in columns: {missing}")
    if len(set(columns)) != len(columns):
        raise ValueError(f"duplicate columns: {columns}")


def _compose_upsert(table: str, columns: list[str], key_cols: list[str]) -> sql.Composed:
    _check(table, columns, key_cols)

    def idents(names: list[str]) -> sql.Composed:
        return sql.SQL(", ").join(sql.Identifier(n) for n in names)

    query = sql.SQL("INSERT INTO {table} ({cols}) VALUES ({vals}) ON CONFLICT ({keys}) ").format(
        table=sql.Identifier(table),
        cols=idents(columns),
        vals=sql.SQL(", ").join(sql.Placeholder(c) for c in columns),
        keys=idents(key_cols),
    )
    non_key = [c for c in columns if c not in key_cols]
    if not non_key:
        return query + sql.SQL("DO NOTHING")
    updates = sql.SQL(", ").join(
        sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in non_key
    )
    return query + sql.SQL("DO UPDATE SET ") + updates


def build_upsert_sql(table: str, columns: list[str], key_cols: list[str]) -> str:
    """Return `INSERT ... ON CONFLICT (keys) DO UPDATE SET` non-key columns, with %(name)s params.

    Raise ValueError when a name is not letters, digits and underscores, or keys are not columns.
    """
    return _compose_upsert(table, columns, key_cols).as_string(None)


def upsert_rows(conn: psycopg.Connection, table: str, rows: list[dict], key_cols: list[str]) -> int:
    """Upsert `rows` (dicts with the same keys) into `table`. Return the number of rows sent.

    The caller owns the transaction: commit, or use `with connect() as conn:`.
    """
    if not rows:
        return 0
    columns = list(rows[0])
    query = _compose_upsert(table, columns, key_cols)
    with conn.cursor() as cur:
        cur.executemany(query, rows)
    return len(rows)
