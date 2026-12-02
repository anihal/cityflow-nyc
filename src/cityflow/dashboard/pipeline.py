"""Queries, shaping and figures for the Pipeline page (``pipeline_runs``).

``started_at`` / ``finished_at`` are real UTC instants (``cityflow.runs.utcnow``), not lake
wall-clock hours, so they are converted to New York time for display.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

LOCAL_TZ = "America/New_York"
RUN_COLUMNS = (
    "run_id, job, started_at, finished_at, records_in, records_out, records_dropped, "
    "late_records, status"
)
VOLUME_LABELS = {
    "records_in": "Records in",
    "records_out": "Records out",
    "records_dropped": "Records dropped",
}
VOLUME_COLORS = {"Records in": "#4C6EF5", "Records out": "#2E8B57", "Records dropped": "#E03131"}


def runs_sql(limit: int = 500) -> tuple[str, tuple]:
    """Most recent runs first."""
    sql = f"SELECT {RUN_COLUMNS} FROM pipeline_runs ORDER BY started_at DESC LIMIT %s"
    return sql, (int(limit),)


def failed_runs_sql(limit: int = 200) -> tuple[str, tuple]:
    """Runs that did not finish with status ``success`` (failed or still running)."""
    sql = (
        f"SELECT {RUN_COLUMNS} FROM pipeline_runs WHERE status <> 'success' "
        "ORDER BY started_at DESC LIMIT %s"
    )
    return sql, (int(limit),)


def job_month_sql() -> tuple[str, tuple]:
    """Run counts and record volumes per job and New York calendar month of the run start."""
    sql = """
        SELECT job,
               date_trunc('month', started_at AT TIME ZONE %s)::date AS month,
               count(*) AS runs,
               count(*) FILTER (WHERE status = 'failed') AS failed,
               coalesce(sum(records_in), 0)::bigint AS records_in,
               coalesce(sum(records_out), 0)::bigint AS records_out,
               coalesce(sum(records_dropped), 0)::bigint AS records_dropped,
               max(started_at) AS last_started
        FROM pipeline_runs
        GROUP BY 1, 2
        ORDER BY 2, 1
    """
    return sql, (LOCAL_TZ,)


def local_time(ts: pd.Series) -> pd.Series:
    """Convert UTC instants to naive New York local time."""
    return pd.to_datetime(ts, utc=True).dt.tz_convert(LOCAL_TZ).dt.tz_localize(None)


def _drop_pct(dropped: pd.Series, records_in: pd.Series) -> pd.Series:
    rin = pd.to_numeric(records_in).astype(float)
    return (100 * pd.to_numeric(dropped).astype(float) / rin.where(rin > 0)).round(2)


def shape_runs(df: pd.DataFrame) -> pd.DataFrame:
    """Add local start/finish times, duration in minutes and drop rate in percent."""
    out = df.copy()
    started = pd.to_datetime(out["started_at"], utc=True)
    finished = pd.to_datetime(out["finished_at"], utc=True)
    out["duration_min"] = ((finished - started).dt.total_seconds() / 60).round(2)
    out["started_at"] = local_time(started)
    out["finished_at"] = local_time(finished)
    out["drop_pct"] = _drop_pct(out["records_dropped"], out["records_in"])
    return out


def job_summary(job_month: pd.DataFrame) -> pd.DataFrame:
    """Totals per job over all months, with drop rate and last start in New York time."""
    cols = ["runs", "failed", "records_in", "records_out", "records_dropped"]
    if job_month.empty:
        return pd.DataFrame(columns=["job", *cols, "drop_pct", "last_started"])
    out = job_month.groupby("job", as_index=False).agg(
        **{c: (c, "sum") for c in cols}, last_started=("last_started", "max")
    )
    out["drop_pct"] = _drop_pct(out["records_dropped"], out["records_in"])
    out["last_started"] = local_time(out["last_started"])
    return out.sort_values("job", ignore_index=True)[["job", *cols, "drop_pct", "last_started"]]


def volume_bars(job_month: pd.DataFrame) -> go.Figure:
    """Grouped bars of records in / out / dropped per job, one panel per month (log scale)."""
    long = job_month.melt(
        id_vars=["job", "month"], value_vars=list(VOLUME_LABELS), var_name="measure"
    )
    long["measure"] = long["measure"].map(VOLUME_LABELS)
    long["month"] = pd.to_datetime(long["month"]).dt.strftime("%b %Y")
    # Log axis: zero bars cannot be drawn, so they become gaps.
    long["value"] = long["value"].astype(float).replace(0, np.nan)
    fig = px.bar(
        long,
        x="job",
        y="value",
        color="measure",
        barmode="group",
        facet_col="month",
        facet_col_wrap=2,
        log_y=True,
        color_discrete_map=VOLUME_COLORS,
        labels={"job": "Job", "value": "Records (log scale)", "measure": ""},
    )
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    fig.update_layout(
        height=420,
        margin={"l": 0, "r": 0, "t": 40, "b": 0},
        legend={"orientation": "h", "y": 1.08, "yanchor": "bottom"},
    )
    return fig
