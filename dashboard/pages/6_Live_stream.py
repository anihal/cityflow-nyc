"""Live stream: 15-minute pickup windows from the Kafka replay and the anomalies flagged on them."""

from __future__ import annotations

import pandas as pd
import streamlit as st
from common import cached_query, page, require_rows

from cityflow.dashboard import analytics as an
from cityflow.dashboard.db import query, wall_clock

page(
    "Live stream",
    "Pickups per zone in 15-minute windows, written by the Spark streaming job, and the zones "
    "where demand or trip time is far from normal for that hour of the week.",
)

with st.sidebar:
    auto = st.toggle("Auto-refresh", value=True)
    every_s = st.select_slider("Refresh every (seconds)", [5, 10, 30, 60], value=10)
    hours = st.select_slider(
        "Look back (hours of stream time)", [1, 3, 6, 12, 24, 48, 168], value=48
    )
    zones = cached_query(an.ZONES_SQL)
    names = {int(r.zone_id): f"{r.zone_id} · {r.zone}" for r in zones.itertuples()}

st.caption(
    "Stream time is the time inside the replayed trips (New York time), not today's clock. "
    "'Look back' counts back from the newest window."
)


@st.fragment(run_every=every_s if auto else None)
def live() -> None:
    # Live data: query without the 5-minute page cache.
    status = query(an.STREAM_STATUS_SQL)
    if not require_rows(status[status["windows"] > 0], "stream windows (stream_zone_15min)"):
        return
    s = status.iloc[0]
    age = an.freshness_seconds(s["last_update"], pd.Timestamp.now(tz="UTC"))
    last_window = wall_clock(pd.Series([s["last_window"]])).iloc[0]

    series = query(*an.stream_series_sql(hours))
    anomalies = an.anomaly_table(query(*an.recent_anomalies_sql(hours, 500)))

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Newest window", f"{last_window:%Y-%m-%d %H:%M}")
    c2.metric(
        "Last write",
        an.age_text(age),
        help="Time since the streaming job last wrote a window (real clock).",
    )
    c3.metric(f"Pickups, last {hours} h", f"{int(series['pickups'].sum()):,}")
    c4.metric(
        "Anomalies flagged", f"{len(anomalies):,}", help=f"In the last {hours} h of stream time."
    )

    st.subheader("City-wide pickups per 15 minutes")
    if not series.empty:
        st.plotly_chart(an.stream_series_figure(series, anomalies))
        st.caption(
            "Markers show windows where at least one zone had a pickup spike (red) or drop "
            "(blue). A window keeps filling while late trips arrive, so the newest points can "
            "rise on the next refresh."
        )

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Latest anomalies")
        if require_rows(anomalies, "anomalies in this period (anomalies)"):
            st.dataframe(
                anomalies[
                    [
                        "window_start",
                        "zone",
                        "borough",
                        "metric_label",
                        "direction",
                        "value",
                        "expected",
                        "vs_expected_pct",
                        "z_score",
                    ]
                ],
                hide_index=True,
                height=360,
                column_config={
                    "window_start": st.column_config.DatetimeColumn(
                        "Window", format="YYYY-MM-DD HH:mm"
                    ),
                    "zone": "Zone",
                    "borough": "Borough",
                    "metric_label": "Metric",
                    "direction": "Type",
                    "value": st.column_config.NumberColumn("Observed", format="%.1f"),
                    "expected": st.column_config.NumberColumn("Expected", format="%.1f"),
                    "vs_expected_pct": st.column_config.NumberColumn(
                        "vs. expected", format="%+.0f%%"
                    ),
                    "z_score": st.column_config.NumberColumn(
                        "z",
                        format="%+.1f",
                        help="Standard deviations from the zone's usual "
                        "level for this hour of the week.",
                    ),
                },
            )
            st.caption(
                "A window is flagged when it is more than 3 standard deviations from the zone's "
                "usual level for that hour of the week (historical baseline). Spikes are flagged at "
                "once; drops only after the window closes, so partly filled windows do not "
                "look like drops."
            )
    with right:
        st.subheader(f"Busiest zones, last {hours} h")
        busiest = query(*an.busiest_zones_sql(hours, 15))
        st.dataframe(
            busiest[["zone", "borough", "pickups", "avg_duration_min"]],
            hide_index=True,
            height=360,
            column_config={
                "zone": "Zone",
                "borough": "Borough",
                "pickups": st.column_config.NumberColumn("Pickups", format="localized"),
                "avg_duration_min": st.column_config.NumberColumn("Avg minutes", format="%.1f"),
            },
        )

    st.subheader("One zone against its usual level")
    ids = list(names)
    default = int(anomalies["zone_id"].iloc[0]) if not anomalies.empty else 161
    zone_id = st.selectbox(
        "Zone",
        ids,
        index=ids.index(default) if default in ids else 0,
        format_func=names.get,
        key="live_zone",
    )
    zone_rows = query(*an.zone_stream_sql(zone_id, hours))
    if require_rows(zone_rows, "stream windows for this zone in this period"):
        st.plotly_chart(an.zone_stream_figure(zone_rows))
        st.caption(
            "The shaded band is the zone's usual pickups for that hour of the week, plus or "
            "minus 3 standard deviations. Pickup spikes and drops flagged above fall outside it; trip-time flags are not shown here. "
            "Windows with no pickups are not stored, so the line skips them."
        )


if require_rows(zones, "taxi zones (zones)"):
    live()
