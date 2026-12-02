"""Read-only Postgres access for the dashboard and the report figures.

``query`` has no Streamlit dependency, so tests and ``cityflow.report`` can use it.
Pages wrap it with ``st.cache_data`` (see ``dashboard/common.py``).
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import psycopg

from cityflow.config import get_settings


def query(
    sql: str, params: dict[str, Any] | tuple | None = None, dsn: str | None = None
) -> pd.DataFrame:
    """Run one SELECT and return the rows as a DataFrame (column names from the cursor)."""
    with psycopg.connect(dsn or get_settings().postgres_dsn, connect_timeout=5) as conn:
        cur = conn.execute(sql, params)
        cols = [d.name for d in cur.description or []]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def wall_clock(ts: pd.Series) -> pd.Series:
    """Turn a stored ``hour_ts`` / ``window_start`` into naive New York wall-clock time.

    The lake stores New York wall-clock time as timestamptz at UTC offset 0, so the UTC
    clock reading is the local reading. Drop the time zone; do not convert.
    """
    ts = pd.to_datetime(ts, utc=True)
    return ts.dt.tz_convert("UTC").dt.tz_localize(None)
