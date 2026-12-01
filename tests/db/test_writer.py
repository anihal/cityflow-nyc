import uuid

import pytest

from cityflow.db.writer import build_upsert_sql, upsert_rows


def test_build_upsert_sql():
    got = build_upsert_sql(
        "forecasts", ["zone_id", "target_hour", "predicted"], ["zone_id", "target_hour"]
    )
    assert got == (
        'INSERT INTO "forecasts" ("zone_id", "target_hour", "predicted") '
        "VALUES (%(zone_id)s, %(target_hour)s, %(predicted)s) "
        'ON CONFLICT ("zone_id", "target_hour") '
        'DO UPDATE SET "predicted" = EXCLUDED."predicted"'
    )


def test_build_upsert_sql_all_key_columns_does_nothing():
    got = build_upsert_sql("zones", ["zone_id"], ["zone_id"])
    assert got.endswith('ON CONFLICT ("zone_id") DO NOTHING')


@pytest.mark.parametrize(
    "table,columns,keys",
    [
        ("zones; drop", ["zone_id"], ["zone_id"]),
        ("zones", ["zone_id", "bad col"], ["zone_id"]),
        ("zones", ["zone_id"], ['zone_id"']),
        ("zones", ["zone_id"], ["borough"]),  # key not in columns
        ("zones", [], []),
    ],
)
def test_build_upsert_sql_rejects_bad_identifier(table, columns, keys):
    with pytest.raises(ValueError):
        build_upsert_sql(table, columns, keys)


def test_upsert_rows_empty_sends_nothing():
    class NoConn:
        def cursor(self):
            raise AssertionError("no query expected")

    assert upsert_rows(NoConn(), "zones", [], ["zone_id"]) == 0


def test_upsert_rows_uses_executemany():
    calls = []

    class Cur:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def executemany(self, query, params):
            calls.append((query, list(params)))

    class Conn:
        def cursor(self):
            return Cur()

    rows = [{"zone_id": 1, "borough": "Bronx"}, {"zone_id": 2, "borough": "Queens"}]
    assert upsert_rows(Conn(), "zones", rows, ["zone_id"]) == 2
    assert len(calls) == 1
    assert calls[0][1] == rows


@pytest.mark.integration
def test_upsert_is_idempotent(pg_dsn):
    from cityflow.db import connect

    table = f"t_upsert_{uuid.uuid4().hex[:8]}"
    rows = [
        {"zone_id": 1, "hour_ts": "2024-01-01T00:00:00Z", "pickups": 5},
        {"zone_id": 2, "hour_ts": "2024-01-01T00:00:00Z", "pickups": 7},
    ]
    with connect(pg_dsn) as conn:
        conn.execute(
            f"CREATE TEMP TABLE {table} (zone_id int, hour_ts timestamptz, pickups int, "
            "PRIMARY KEY (zone_id, hour_ts))"
        )
        assert upsert_rows(conn, table, rows, ["zone_id", "hour_ts"]) == 2
        assert upsert_rows(conn, table, rows, ["zone_id", "hour_ts"]) == 2
        assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 2
        rows[0]["pickups"] = 9
        upsert_rows(conn, table, rows, ["zone_id", "hour_ts"])
        assert conn.execute(f"SELECT pickups FROM {table} WHERE zone_id = 1").fetchone()[0] == 9
