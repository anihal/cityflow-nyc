"""Demand map: pickups or drop-offs per taxi zone for a chosen period and service set."""

from __future__ import annotations

from pathlib import Path

import streamlit as st
from common import cached_query, page, require_rows

from cityflow.config import get_settings
from cityflow.dashboard import demand, geo
from cityflow.dashboard.db import wall_clock

page(
    "Demand map",
    "Trips per taxi zone, averaged per day over the chosen period. "
    "Zones outlined in pink are inside the Manhattan Congestion Relief Zone (CBD).",
)


@st.cache_data(show_spinner="Preparing zone shapes…")
def load_geojson(shp_zip: str, out: str) -> dict:
    return geo.zone_geojson(Path(shp_zip), Path(out))


span = cached_query(*demand.data_range_sql())
if not require_rows(span.dropna(), "trip demand (zone_hour_demand)"):
    st.stop()
first = wall_clock(span["first_hour"]).iloc[0]
last = wall_clock(span["last_hour"]).iloc[0]
default_start, default_end = demand.last_full_month(first, last)

# --- Controls ------------------------------------------------------------------------------
with st.sidebar:
    st.header("Filters")
    picked = st.date_input(
        "Period (New York dates)",
        value=(default_start, default_end),
        min_value=first.date(),
        max_value=last.date(),
        help="Defaults to the last full month loaded.",
    )
    services = st.multiselect(
        "Services",
        options=list(demand.DEMAND_SERVICES),
        default=list(demand.DEMAND_SERVICES),
        format_func=demand.SERVICE_LABELS.get,
    )
    measure = st.radio(
        "Measure", ["Pickups", "Drop-offs"], horizontal=True, help="Trips starting or ending."
    )
    log_color = st.toggle(
        "Log colour scale",
        value=True,
        help="Demand spans several orders of magnitude; a log scale shows outer-borough detail.",
    )

if not isinstance(picked, tuple) or len(picked) != 2:
    st.info("Pick an end date to complete the period.")
    st.stop()
start, end = picked
if not services:
    st.warning("Choose at least one service.")
    st.stop()

totals = cached_query(*demand.zone_totals_sql(start, end, services))
if not require_rows(totals, "taxi zones (zones table)"):
    st.stop()
zones = demand.shape_zone_totals(totals, start, end)
value_col = "pickups_per_day" if measure == "Pickups" else "dropoffs_per_day"
value_label = f"{measure} per day"
days = (end - start).days + 1

# --- KPIs ----------------------------------------------------------------------------------
total = zones["pickups"].sum()
cbd_share = zones.loc[zones["in_cbd"], "pickups"].sum() / total * 100 if total else 0.0
busiest = zones.iloc[0]
k1, k2, k3, k4 = st.columns(4)
k1.metric(
    "Pickups in period",
    demand.human_count(total),
    f"{days} days",
    delta_arrow="off",
    delta_color="off",
    border=True,
)
k2.metric("Pickups per day", demand.human_count(total / days), border=True)
k3.metric(
    "Share starting in the CBD",
    f"{cbd_share:.1f}%",
    help="Pickups in the 38 Manhattan CBD zones as a share of all pickups in the selection.",
    border=True,
)
k4.metric(
    "Busiest zone",
    busiest["zone"],
    f"{busiest['pickups_per_day']:,.0f} pickups/day",
    delta_arrow="off",
    delta_color="off",
    border=True,
)
if total == 0:
    st.info("No trips for this period and service set. Pick another period.")

# --- Map -----------------------------------------------------------------------------------
settings = get_settings()
shp_zip = settings.raw_dir / "zones" / "taxi_zones.zip"
cache = settings.data_dir / "ref" / "zones" / "zones.geojson"
if cache.exists() or shp_zip.exists():
    geojson = load_geojson(str(shp_zip), str(cache))
    st.plotly_chart(
        demand.zone_choropleth(
            zones, geojson, value=value_col, value_label=value_label, log_color=log_color
        ),
        width="stretch",
    )
    st.caption(
        f"{value_label}, {start:%d %b %Y} – {end:%d %b %Y}, "
        f"{', '.join(demand.SERVICE_LABELS[s] for s in services)}. Hover a zone for details."
    )
else:
    st.warning(
        f"Taxi zone shapes not found at `{shp_zip}`. Download them with "
        "`python -m cityflow.ingest --sources zones --start 2024-01 --end 2024-01` "
        "(set `CITYFLOW_DATA_DIR` to the data folder), then reload."
    )

# --- Busiest zones -------------------------------------------------------------------------
left, right = st.columns([3, 2])
with left:
    st.subheader("Busiest zones")
    st.plotly_chart(
        demand.top_zones_bar(zones, n=15, value=value_col, value_label=value_label),
        width="stretch",
    )
with right:
    st.subheader("All zones")
    st.dataframe(
        zones[
            [
                "rank",
                "zone",
                "borough",
                "in_cbd",
                "pickups_per_day",
                "dropoffs_per_day",
                "share_pct",
            ]
        ],
        hide_index=True,
        height=440,
        column_config={
            "rank": st.column_config.NumberColumn("#", width="small"),
            "zone": "Zone",
            "borough": "Borough",
            "in_cbd": st.column_config.CheckboxColumn("CBD"),
            "pickups_per_day": st.column_config.NumberColumn("Pickups/day", format="%.0f"),
            "dropoffs_per_day": st.column_config.NumberColumn("Drop-offs/day", format="%.0f"),
            "share_pct": st.column_config.NumberColumn("Share", format="%.2f%%"),
        },
    )
    st.download_button(
        "Download zone totals (CSV)",
        zones.to_csv(index=False).encode(),
        file_name=f"zone_demand_{start}_{end}.csv",
        mime="text/csv",
    )
