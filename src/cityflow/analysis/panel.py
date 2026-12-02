"""Zone-day panel for the congestion pricing study, read from PostgreSQL into pandas.

``hour_ts`` holds New York wall-clock time at UTC offset 0, so ``hour_ts AT TIME ZONE 'UTC'``
gives the wall-clock timestamp and its date is the New York calendar date.

The panel is dense: every zone x every loaded date x every service. A missing cell has 0 trips
and no averages. A month counts as loaded only when every service in ``SERVICES`` has rows in
it; this keeps a half-finished backfill from looking like a drop in demand.
"""

from __future__ import annotations

import io
from datetime import date

import pandas as pd

from cityflow.config import CONGESTION_PRICING_START

# Demand services (Sprint 3 shared contract). Plain `fhv` has no fares and few zones.
SERVICES = ("yellow", "green", "fhvhv")

SERVICE_LIST_SQL = ", ".join(f"'{s}'" for s in SERVICES)

DAILY_SQL = f"""
SELECT zone_id,
       (hour_ts AT TIME ZONE 'UTC')::date AS date,
       service,
       sum(pickups) AS trips,
       sum(avg_duration_min * pickups) / nullif(sum(pickups) FILTER (
           WHERE avg_duration_min IS NOT NULL), 0) AS avg_duration_min,
       sum(avg_fare * pickups) / nullif(sum(pickups) FILTER (
           WHERE avg_fare IS NOT NULL), 0) AS avg_fare,
       sum(cbd_fee_total) AS cbd_fee_total
FROM zone_hour_demand
WHERE service IN ({SERVICE_LIST_SQL})
GROUP BY 1, 2, 3
"""

SUBWAY_SQL = """
SELECT zone_id, (hour_ts AT TIME ZONE 'UTC')::date AS date, sum(entries) AS subway_entries
FROM subway_hourly_zone
GROUP BY 1, 2
"""

# CSV writes booleans as t/f; send 0/1 instead.
ZONES_SQL = "SELECT zone_id, in_cbd::int AS in_cbd FROM zones"

PANEL_COLUMNS = [
    "zone_id",
    "date",
    "service",
    "trips",
    "avg_duration_min",
    "avg_fare",
    "cbd_fee_total",
    "subway_entries",
    "in_cbd",
    "post",
    "week",
]


def read_frame(conn, query: str) -> pd.DataFrame:
    """Run `query` with COPY ... TO STDOUT and return the result as a DataFrame.

    COPY is much faster than fetching millions of Python tuples.
    """
    buf = io.BytesIO()
    copy_sql = f"COPY ({query}) TO STDOUT WITH (FORMAT csv, HEADER true)"
    with conn.cursor() as cur, cur.copy(copy_sql) as copy:
        for chunk in copy:
            buf.write(chunk)
    buf.seek(0)
    return pd.read_csv(buf)


def week_start(d):
    """Return the Monday on or before `d` (a date or a datetime-like Series)."""
    if isinstance(d, pd.Series):
        ts = pd.to_datetime(d)
        return (ts - pd.to_timedelta(ts.dt.day_of_week, unit="D")).dt.date
    return date.fromordinal(d.toordinal() - d.weekday())


def complete_months(frame: pd.DataFrame, time_col: str) -> set[tuple[int, int]]:
    """Return the (year, month) pairs in which every service in SERVICES has rows."""
    ts = pd.to_datetime(frame[time_col])
    present = (
        pd.DataFrame({"y": ts.dt.year, "m": ts.dt.month, "s": frame["service"]})
        .drop_duplicates()
        .groupby(["y", "m"])["s"]
        .nunique()
    )
    return {(int(y), int(m)) for (y, m), n in present.items() if n == len(SERVICES)}


def assemble_panel(daily: pd.DataFrame, subway: pd.DataFrame, zones: pd.DataFrame) -> pd.DataFrame:
    """Build the dense zone-day panel from the three query results (see module docstring)."""
    daily = daily.copy()
    daily["date"] = pd.to_datetime(daily["date"]).dt.date
    months = complete_months(daily, "date")
    dates = sorted(d for d in set(daily["date"]) if (d.year, d.month) in months)

    grid = pd.MultiIndex.from_product(
        [sorted(zones["zone_id"]), dates, list(SERVICES)], names=["zone_id", "date", "service"]
    ).to_frame(index=False)
    panel = grid.merge(daily, on=["zone_id", "date", "service"], how="left")
    panel["trips"] = panel["trips"].fillna(0).astype(int)
    panel["cbd_fee_total"] = panel["cbd_fee_total"].fillna(0.0)

    # Subway: a zone with no row on a date that has subway data had 0 entries; dates without
    # any subway data stay NaN (not loaded).
    subway = subway.copy()
    subway["date"] = pd.to_datetime(subway["date"]).dt.date
    subway_dates = set(subway["date"])
    panel = panel.merge(subway, on=["zone_id", "date"], how="left")
    loaded = panel["date"].isin(subway_dates)
    panel.loc[loaded, "subway_entries"] = panel.loc[loaded, "subway_entries"].fillna(0)

    panel = panel.merge(zones[["zone_id", "in_cbd"]], on="zone_id", how="left")
    panel["in_cbd"] = panel["in_cbd"].fillna(0).astype(bool)
    panel["post"] = panel["date"] >= date.fromisoformat(CONGESTION_PRICING_START)
    panel["week"] = week_start(panel["date"]) if len(panel) else pd.Series(dtype=object)
    return panel[PANEL_COLUMNS]


def zone_day_panel(conn) -> pd.DataFrame:
    """Per (zone_id, date, service): trips, avg_duration_min, avg_fare, cbd_fee_total, plus
    subway_entries per (zone_id, date), in_cbd, post (date >= CONGESTION_PRICING_START), week.
    """
    return assemble_panel(
        read_frame(conn, DAILY_SQL), read_frame(conn, SUBWAY_SQL), read_frame(conn, ZONES_SQL)
    )
