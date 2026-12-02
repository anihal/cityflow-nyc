"""Pipeline: batch job runs, record volumes and failures from ``pipeline_runs``."""

from __future__ import annotations

import streamlit as st
from common import cached_query, page, require_rows

from cityflow.dashboard import pipeline
from cityflow.dashboard.demand import human_count

page(
    "Pipeline",
    "One row per batch job run (clean, aggregate, context joins, models). "
    "Times are New York local time.",
)

job_month = cached_query(*pipeline.job_month_sql())
if not require_rows(job_month, "pipeline runs (pipeline_runs)"):
    st.stop()
runs = pipeline.shape_runs(cached_query(*pipeline.runs_sql(limit=500)))
failed = pipeline.shape_runs(cached_query(*pipeline.failed_runs_sql(limit=200)))
summary = pipeline.job_summary(job_month)

# --- KPIs ----------------------------------------------------------------------------------
latest = runs.iloc[0]
k1, k2, k3, k4 = st.columns(4)
k1.metric("Runs recorded", f"{int(summary['runs'].sum()):,}", border=True)
k2.metric("Jobs", f"{len(summary)}", border=True)
n_failed = int(summary["failed"].sum())
k3.metric(
    "Failed runs",
    f"{n_failed}",
    help="Runs with status 'failed'. Runs still marked 'running' are listed below too.",
    border=True,
)
k4.metric(
    "Last run",
    f"{latest['started_at']:%d %b %H:%M}",
    f"{latest['job']} · {latest['status']}",
    delta_color="normal" if latest["status"] == "success" else "inverse",
    delta_arrow="off",
    border=True,
)

volume_cols = {
    "records_in": st.column_config.NumberColumn("Records in", format="localized"),
    "records_out": st.column_config.NumberColumn("Records out", format="localized"),
    "records_dropped": st.column_config.NumberColumn("Dropped", format="localized"),
    "drop_pct": st.column_config.NumberColumn("Dropped %", format="%.2f%%"),
}

# --- By job --------------------------------------------------------------------------------
st.subheader("By job")
st.dataframe(
    summary,
    hide_index=True,
    column_config={
        "job": "Job",
        "runs": "Runs",
        "failed": "Failed",
        **volume_cols,
        "last_started": st.column_config.DatetimeColumn("Last start", format="YYYY-MM-DD HH:mm"),
    },
)
st.caption(
    f"{human_count(summary['records_in'].sum())} records read in total. Records in/out mean "
    "different things per job: clean_trips reads raw trips and writes clean trips; aggregate "
    "reads clean trips and writes zone-hour rows."
)

st.subheader("Record volumes by job and month")
st.plotly_chart(pipeline.volume_bars(job_month), width="stretch")
st.caption("Summed over all runs that started in the month (New York time). Log scale.")

# --- Failures ------------------------------------------------------------------------------
st.subheader("Failed or unfinished runs")
if failed.empty:
    st.success("No failed or unfinished runs.")
else:
    st.dataframe(
        failed[["started_at", "job", "status", "run_id", "duration_min", "records_in"]],
        hide_index=True,
        column_config={
            "started_at": st.column_config.DatetimeColumn("Started", format="YYYY-MM-DD HH:mm"),
            "job": "Job",
            "status": "Status",
            "run_id": "Run id",
            "duration_min": st.column_config.NumberColumn("Minutes", format="%.1f"),
            "records_in": volume_cols["records_in"],
        },
    )

# --- Recent runs ---------------------------------------------------------------------------
st.subheader("Recent runs")
jobs = st.multiselect("Jobs", sorted(runs["job"].unique()), placeholder="All jobs")
shown = runs[runs["job"].isin(jobs)] if jobs else runs
st.dataframe(
    shown[
        [
            "started_at",
            "job",
            "status",
            "duration_min",
            "records_in",
            "records_out",
            "records_dropped",
            "drop_pct",
            "late_records",
            "run_id",
        ]
    ],
    hide_index=True,
    column_config={
        "started_at": st.column_config.DatetimeColumn("Started", format="YYYY-MM-DD HH:mm:ss"),
        "job": "Job",
        "status": "Status",
        "duration_min": st.column_config.NumberColumn("Minutes", format="%.1f"),
        **volume_cols,
        "late_records": st.column_config.NumberColumn("Late", format="localized"),
        "run_id": "Run id",
    },
)
st.caption(f"Latest {len(runs)} runs (up to 500).")
