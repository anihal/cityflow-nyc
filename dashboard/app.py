"""CityFlow dashboard: Overview page (KPIs, monthly volume and links to every page)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st
from common import cached_query, page, require_rows

from cityflow.dashboard import demand
from cityflow.dashboard.db import wall_clock
from cityflow.dashboard.pipeline import local_time

page(
    "CityFlow NYC",
    "Urban mobility analytics for New York City: taxi and ride-hail demand by zone and hour, "
    "congestion pricing effects, weather, forecasts and a live trip stream.",
)

PAGES = [
    ("1_Demand_map.py", "Demand map", ":material/map:", "Pickups by taxi zone for any period."),
    ("2_Trends.py", "Trends", ":material/show_chart:", "Monthly, daily and hour-of-week demand."),
    (
        "3_Congestion_pricing.py",
        "Congestion pricing",
        ":material/toll:",
        "Effect of the 2025-01-05 Manhattan CBD toll.",
    ),
    ("4_Weather.py", "Weather", ":material/rainy:", "Rain, snow and holiday effects on demand."),
    ("5_Forecast.py", "Forecast", ":material/query_stats:", "Next-hours demand forecasts."),
    ("6_Live_stream.py", "Live stream", ":material/sensors:", "15-minute windows and anomalies."),
    ("7_Pipeline.py", "Pipeline", ":material/conveyor_belt:", "Job runs and record volumes."),
]
PAGES_DIR = Path(__file__).parent / "pages"

try:
    span = cached_query(*demand.data_range_sql())
except Exception as exc:  # noqa: BLE001 - show any connection problem on the page
    st.error(f"Cannot read PostgreSQL: {exc}")
    st.stop()

has_demand = not span.empty and span["first_hour"].notna().all()
monthly = cached_query(*demand.monthly_by_service_sql()) if has_demand else pd.DataFrame()
zones = cached_query(
    "SELECT count(*) AS zones, count(*) FILTER (WHERE in_cbd) AS cbd_zones FROM zones"
)
last_run = cached_query(
    "SELECT job, status, started_at, finished_at FROM pipeline_runs "
    "ORDER BY started_at DESC LIMIT 1"
)

# --- KPI tiles -----------------------------------------------------------------------------
c1, c2, c3, c4 = st.columns(4)
if has_demand and not monthly.empty:
    first, last = wall_clock(span["first_hour"]).iloc[0], wall_clock(span["last_hour"]).iloc[0]
    c1.metric(
        "Trips loaded",
        demand.human_count(monthly["pickups"].sum()),
        help="Pickups in zone_hour_demand, summed over yellow, green and Uber/Lyft (HVFHV).",
        chart_data=monthly.groupby("month")["pickups"].sum().tolist(),
        chart_type="bar",
        border=True,
    )
    c2.metric(
        "Months covered",
        f"{monthly['month'].nunique()}",
        f"{first:%b %Y} – {last:%b %Y}",
        delta_color="off",
        delta_arrow="off",
        help=f"Loaded hours: {first:%Y-%m-%d %H:%M} to {last:%Y-%m-%d %H:%M} (New York time).",
        border=True,
    )
else:
    c1.metric("Trips loaded", "0", border=True)
    c2.metric("Months covered", "0", border=True)

n_zones = int(zones["zones"].iloc[0]) if not zones.empty else 0
c3.metric(
    "Taxi zones",
    f"{n_zones}",
    f"{int(zones['cbd_zones'].iloc[0])} in the Manhattan CBD" if n_zones else None,
    delta_color="off",
    delta_arrow="off",
    border=True,
)
if last_run.empty:
    c4.metric("Last pipeline run", "none yet", border=True)
else:
    run = last_run.iloc[0]
    started = local_time(last_run["started_at"]).iloc[0]
    c4.metric(
        "Last pipeline run",
        f"{started:%d %b %H:%M}",
        f"{run['job']} · {run['status']}",
        delta_color="normal" if run["status"] == "success" else "inverse",
        delta_arrow="off",
        help="Start time of the latest pipeline_runs row, New York time.",
        border=True,
    )

# --- Monthly volume ------------------------------------------------------------------------
st.subheader("Trips per month by service")
if require_rows(monthly, "trip demand (zone_hour_demand)"):
    st.plotly_chart(demand.monthly_bars(demand.monthly_frame(monthly)), width="stretch")
    st.caption(
        "Pickups per calendar month (New York time). Uber / Lyft = high-volume for-hire "
        "vehicle (HVFHV) trips. A month that is still loading shows as a short bar."
    )

# --- Page links ----------------------------------------------------------------------------
st.subheader("Explore")
cols = st.columns(2)
available = [p for p in PAGES if (PAGES_DIR / p[0]).exists()]
for i, (file, label, icon, blurb) in enumerate(available):
    with cols[i % 2]:
        st.page_link(f"pages/{file}", label=label, icon=icon)
        st.caption(blurb)
