"""Trends: monthly and daily demand, the weekly rhythm, and CBD vs. the rest of the city."""

from __future__ import annotations

import pandas as pd
import streamlit as st
from common import cached_query, page, require_rows

from cityflow.config import CONGESTION_PRICING_START
from cityflow.dashboard import demand
from cityflow.dashboard.db import wall_clock

page(
    "Trends",
    "How trip demand moves month to month, day to day and across the week. "
    "All dates and hours are New York time.",
)

span = cached_query(*demand.data_range_sql())
if not require_rows(span.dropna(), "trip demand (zone_hour_demand)"):
    st.stop()
first = wall_clock(span["first_hour"]).iloc[0].date()
last = wall_clock(span["last_hour"]).iloc[0].date()
toll_start = pd.Timestamp(CONGESTION_PRICING_START).date()

# --- Controls ------------------------------------------------------------------------------
with st.sidebar:
    st.header("Filters")
    picked = st.date_input(
        "Period (New York dates)",
        value=(first, last),
        min_value=first,
        max_value=last,
        help="Applies to the daily, weekly-rhythm and CBD charts. Defaults to everything loaded.",
    )
    services = st.multiselect(
        "Services",
        options=list(demand.DEMAND_SERVICES),
        default=list(demand.DEMAND_SERVICES),
        format_func=demand.SERVICE_LABELS.get,
    )
    area = st.selectbox(
        "Area",
        list(demand.AREAS),
        help="Pickup zone filter. 'Manhattan CBD' = the 38 zones in the congestion relief zone.",
    )
    rolling = st.slider("Smoothing (days)", 1, 28, 7, help="Centred rolling mean on daily lines.")

if not isinstance(picked, tuple) or len(picked) != 2:
    st.info("Pick an end date to complete the period.")
    st.stop()
start, end = picked
if not services:
    st.warning("Choose at least one service.")
    st.stop()
where = f"{area}, {', '.join(demand.SERVICE_LABELS[s] for s in services)}"

# --- Monthly -------------------------------------------------------------------------------
st.subheader("Pickups per month")
monthly = cached_query(*demand.monthly_by_service_sql(services, area))
if require_rows(monthly, "trip demand for this filter"):
    mframe = demand.monthly_frame(monthly)
    st.plotly_chart(demand.monthly_bars(mframe), width="stretch")
    total = mframe.sum(axis=1)
    if len(total) >= 13:
        latest = total.index[-1]
        year_ago = latest - pd.DateOffset(years=1)
        if year_ago in total.index and total[year_ago]:
            change = (total[latest] / total[year_ago] - 1) * 100
            st.caption(
                f"{where}: {latest:%B %Y} vs. {year_ago:%B %Y}: {change:+.1f}% "
                "(the latest month may still be loading)."
            )
    else:
        st.caption(where)

# --- Daily ---------------------------------------------------------------------------------
st.subheader("Pickups per day")
daily = cached_query(*demand.daily_sql(start, end, services, area))
if require_rows(daily, "trip demand for this period"):
    dframe = demand.daily_frame(daily)
    st.plotly_chart(
        demand.daily_lines(dframe, rolling_days=rolling, show_total=len(services) > 1),
        width="stretch",
    )
    st.caption(
        f"{where}. Thin lines: daily counts. Thick lines: {rolling}-day centred mean."
        if rolling > 1
        else where
    )
    st.download_button(
        "Download daily series (CSV)",
        dframe.to_csv().encode(),
        file_name=f"daily_pickups_{start}_{end}.csv",
        mime="text/csv",
    )

# --- Weekly rhythm -------------------------------------------------------------------------
st.subheader("Weekly rhythm")
profile = cached_query(*demand.hour_dow_sql(start, end, services, area))
if require_rows(profile, "trip demand for this period"):
    matrix = demand.hour_dow_matrix(profile, start, end)
    st.plotly_chart(demand.hour_dow_heatmap(matrix), width="stretch")
    peak_day, peak_hour = matrix.stack().idxmax()
    st.caption(
        f"Average pickups per hour, {start:%d %b %Y} – {end:%d %b %Y}, {where}. "
        f"Busiest slot: {peak_day} {peak_hour:02d}:00 "
        f"({matrix.loc[peak_day, peak_hour]:,.0f} pickups per hour)."
    )

# --- CBD vs. rest of the city --------------------------------------------------------------
st.subheader("Manhattan CBD vs. the rest of the city")
indexed = st.toggle(
    "Index to the pre-toll mean (= 100)",
    value=True,
    help="Divide each line by its mean before 2025-01-05 so the two areas share one scale. "
    "With no pre-toll days in the period, the first 28 days are the base.",
)
cbd = cached_query(*demand.cbd_daily_sql(start, end, services))
if require_rows(cbd, "trip demand for this period"):
    cframe = demand.cbd_frame(cbd)
    plot = demand.index_to_baseline(cframe, before=toll_start) if indexed else cframe
    marked = start <= toll_start <= end
    st.plotly_chart(
        demand.cbd_lines(
            plot,
            mark=toll_start if marked else None,
            rolling_days=max(rolling, 1),
            y_title="Index (pre-toll mean = 100)" if indexed else "Pickups per day",
        ),
        width="stretch",
    )
    st.caption(
        "Pickups in the 38 CBD zones vs. all other zones (area filter does not apply). "
        + (
            "The dashed line marks the start of congestion pricing on 5 Jan 2025. "
            if marked
            else ""
        )
        + "See the Congestion pricing page for the difference-in-differences estimate."
    )
