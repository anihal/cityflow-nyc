"""Full CLI paths against the Docker PostgreSQL, on synthetic data.

Temporary tables with the real table names shadow the real ones (``pg_temp`` comes first in
the search path), and the transaction rolls back, so real data is never read or changed.
"""

from datetime import date, datetime, time

import numpy as np
import pytest

from cityflow.analysis import congestion_did, weather_effects
from cityflow.analysis.panel import zone_day_panel
from cityflow.config import get_settings

pytestmark = pytest.mark.integration

TABLES = [
    "zone_hour_demand",
    "subway_hourly_zone",
    "zones",
    "weather_hourly",
    "congestion_did",
    "weather_effects",
    "pipeline_runs",
]


def _copy(cur, table, columns, rows):
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


@pytest.fixture
def synthetic_db(make_did_panel):
    psycopg = pytest.importorskip("psycopg")
    try:
        conn = psycopg.connect(get_settings().postgres_dsn, connect_timeout=3)
    except psycopg.OperationalError as err:
        pytest.skip(f"PostgreSQL not reachable: {err}")
    panel = make_did_panel(n_zones=12, n_cbd=4, start=date(2024, 6, 3), end=date(2025, 2, 28))
    rng = np.random.default_rng(5)
    with conn.cursor() as cur:
        for table in TABLES:
            cur.execute(
                f"CREATE TEMP TABLE {table} (LIKE public.{table} INCLUDING ALL) ON COMMIT DROP"
            )
        noon = time(12)
        _copy(
            cur,
            "zone_hour_demand",
            [
                "zone_id",
                "hour_ts",
                "service",
                "pickups",
                "avg_duration_min",
                "avg_fare",
                "cbd_fee_total",
            ],
            (
                (
                    r.zone_id,
                    datetime.combine(r.date, noon),
                    r.service,
                    r.trips,
                    r.avg_duration_min,
                    r.avg_fare,
                    0.75 * r.trips * (r.in_cbd and r.post),
                )
                for r in panel.itertuples()
            ),
        )
        subway = panel.drop_duplicates(["zone_id", "date"])
        _copy(
            cur,
            "subway_hourly_zone",
            ["zone_id", "hour_ts", "entries"],
            (
                (r.zone_id, datetime.combine(r.date, noon), r.subway_entries)
                for r in subway.itertuples()
            ),
        )
        zones = panel.drop_duplicates("zone_id")
        _copy(
            cur, "zones", ["zone_id", "in_cbd"], ((r.zone_id, r.in_cbd) for r in zones.itertuples())
        )
        hours = np.arange(
            np.datetime64("2024-06-01T00"), np.datetime64("2025-03-01T00"), np.timedelta64(1, "h")
        )
        precip = np.where(rng.random(len(hours)) < 0.1, 2.0, 0.0)
        snow = np.where(rng.random(len(hours)) < 0.02, 1.0, 0.0)
        _copy(
            cur,
            "weather_hourly",
            ["hour_ts", "temp_c", "precip_mm", "snow_mm"],
            (
                (h.astype(datetime), 10.0, float(p), float(s))
                for h, p, s in zip(hours, precip, snow, strict=True)
            ),
        )
    yield conn
    conn.rollback()
    conn.close()


def test_zone_day_panel_from_postgres(synthetic_db):
    panel = zone_day_panel(synthetic_db)
    assert panel["zone_id"].nunique() == 12
    assert panel["in_cbd"].sum() == 4 * panel["date"].nunique() * 3
    assert panel.loc[panel.date < date(2025, 1, 5), "post"].eq(False).all()
    assert panel.loc[panel.date >= date(2025, 1, 5), "post"].all()


def test_congestion_did_cli_writes_rows(synthetic_db, capsys):
    results = congestion_did.run(synthetic_db)
    out = capsys.readouterr().out
    assert "CBD fee check" in out
    with synthetic_db.cursor() as cur:
        cur.execute("SELECT metric, estimate, std_error FROM congestion_did")
        rows = {m: (e, s) for m, e, s in cur.fetchall()}
        cur.execute("SELECT job, records_out FROM pipeline_runs")
        runs = cur.fetchall()
    assert len(rows) == len(results) == 26  # 13 metrics and 13 placebos
    assert rows["log_trips_fhvhv"][0] == pytest.approx(0.2, abs=0.03)
    assert abs(rows["log_trips_fhvhv_placebo"][0]) < 0.03
    assert runs == [("congestion_did", 26)]


def test_weather_effects_cli_writes_rows(synthetic_db):
    out = weather_effects.run(synthetic_db)
    with synthetic_db.cursor() as cur:
        cur.execute("SELECT factor, metric, n FROM weather_effects ORDER BY 1, 2")
        rows = cur.fetchall()
    assert len(rows) == len(out) == 6
    assert {r[0] for r in rows} == {"rain", "snow", "holiday"}
