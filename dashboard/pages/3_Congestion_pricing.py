"""Congestion pricing: CBD vs. rest-of-NYC demand around the 2025-01-05 toll, and DiD estimates."""

from __future__ import annotations

import streamlit as st
from common import cached_query, page, require_rows

from cityflow.dashboard import analytics as an

page(
    "Congestion pricing",
    "Did the Manhattan Central Business District (CBD) toll, in force since "
    f"{an.TOLL_START:%B %-d, %Y}, change taxi and ride-hail demand in the toll zone?",
)

with st.sidebar:
    services = st.multiselect(
        "Services",
        list(an.SERVICES),
        default=list(an.SERVICES),
        format_func=lambda s: an.SERVICE_LABELS.get(s, s),
    )
    scale = st.radio(
        "Trend scale",
        ["index", "pickups"],
        format_func=lambda v: "Index (pre-toll week = 100)" if v == "index" else "Weekly pickups",
    )

# ---------------------------------------------------------------- trend
st.subheader("Weekly pickups: CBD vs. the rest of NYC")
if not services:
    st.warning("Pick at least one service in the sidebar.")
    st.stop()

sql, params = an.cbd_weekly_sql("2024-01-01", "2026-01-01", tuple(services))
with st.spinner("Summing weekly pickups..."):
    weekly = cached_query(sql, params)
trend = an.weekly_cbd_trend(weekly)

if require_rows(trend, "zone-hour demand (zone_hour_demand)"):
    raw = an.naive_did(trend)
    if raw:
        c1, c2, c3 = st.columns(3)
        c1.metric("CBD: avg week after vs. before", f"{raw['cbd_change_pct']:+.1f}%")
        c2.metric("Rest of NYC: after vs. before", f"{raw['rest_change_pct']:+.1f}%")
        c3.metric(
            "CBD relative to rest of NYC",
            f"{raw['gap_pct']:+.1f}%",
            help="(1 + CBD change) / (1 + rest-of-NYC change) - 1. A simple before/after gap.",
        )
        st.caption(
            f"Raw comparison of {raw['post_weeks']} full weeks after the toll with "
            f"{raw['pre_weeks']} full weeks before it ({raw['basis']}); the week of the toll "
            "start is left out. Comparing with the same weeks a year earlier removes most of "
            "the season, but not other changes between years: read it as a first look. The "
            "difference-in-differences estimates below control for more."
        )
    else:
        st.caption("The before/after comparison needs full weeks on both sides of the toll start.")
    st.plotly_chart(an.cbd_trend_figure(trend, scale))
    st.caption(
        "Each line sums pickups (yellow, green and Uber/Lyft unless filtered) over a full "
        "Monday-to-Sunday week; partial weeks are dropped. The index puts both groups on one "
        "scale: 100 is the group's average pre-toll week. If the toll cut demand in the CBD, "
        "the red line drops below the blue line after the dashed line. Holiday weeks dip for "
        "both groups."
    )

# ---------------------------------------------------------------- DiD
st.subheader("Difference-in-differences estimates")
st.caption(
    "Compares the change in CBD zones with the change in all other zones, on zone-days from "
    "Jan 5 to Jun 30 of 2025 (toll) and of 2024 (same calendar days, no toll), so CBD and "
    "non-CBD seasonal patterns cancel. Zone and week fixed effects remove fixed zone "
    "differences and city-wide shocks. 95% confidence intervals use standard errors "
    "clustered by zone."
)
did_raw = cached_query("SELECT * FROM congestion_did ORDER BY metric")
did = an.did_table(did_raw)
if require_rows(did, "difference-in-differences results (congestion_did)"):
    pct = did[did["unit"] == "%"]
    if not pct.empty:
        st.markdown("**Volume effects** (percent change in the CBD caused by the toll)")
        st.plotly_chart(an.effects_figure(pct))
    level = did[did["unit"] != "%"]
    st.markdown("**All estimates**")
    st.dataframe(
        did[["outcome", "service", "effect_text", "significant", "pretrend"]],
        hide_index=True,
        column_config={
            "outcome": "Outcome",
            "service": "Service",
            "effect_text": st.column_config.TextColumn(
                "Effect (95% CI)", help="Percent for counts; minutes or dollars otherwise."
            ),
            "significant": st.column_config.CheckboxColumn(
                "CI excludes 0", help="The 95% interval does not include zero."
            ),
            "pretrend": st.column_config.TextColumn(
                "Pre-trend check",
                help="Placebo test on 2024 data with a fake start date (2024-04-01). "
                "'passes' = no effect found where none should exist.",
            ),
        },
    )

    if not level.empty:
        st.caption(
            "Fare and duration effects are in dollars and minutes per trip, on zone-days "
            "with at least one trip."
        )

    fails = did[did["pretrend"] == "fails"]
    if not fails.empty:
        st.warning(
            "Pre-trend check fails for: "
            + ", ".join(fails["label"])
            + ". CBD and other zones were already moving apart before the toll, so these "
            "estimates may mix the toll with an older trend."
        )
    with st.expander("How to read these numbers"):
        st.markdown(
            """
- **Effect:** the change in CBD zones after the toll, beyond the change in other zones.
  For trip and subway counts, -10% means about 10% fewer trips than the CBD would have had
  without the toll (log model, `exp(b) - 1`).
- **95% CI:** the range of effects consistent with the data. If it includes 0, the data
  cannot rule out no effect.
- **Key assumption (parallel trends):** without the toll, CBD and other zones would have
  changed by the same percent. The placebo test checks this on 2024 data with a fake
  start date (2024-04-01); a "fails" result weakens the estimate. That test also compares
  spring with winter, so read a "fails" as a warning, not a proof.
- **Yellow taxis:** in 2025, app-booked yellow trips (flex fares) roughly tripled in Brooklyn,
  Queens and the Bronx. That change outside the CBD is not caused by the toll, so the
  yellow-only estimates are not reliable. Use the "all services" and high-volume FHV rows.
- **Caveats:** other zones can be affected too (trips shift to just outside the CBD), which
  biases the comparison. Each zone counts equally, so the effect is for a typical zone, not
  for total trips. Zones with under one trip a day before the toll are left out. Green cabs
  may not pick up in the CBD, so there is no green-only estimate; green trips count in
  "all services".
"""
        )
        means = did_raw[~did_raw["metric"].str.endswith(an.PLACEBO_SUFFIX)]
        st.markdown(
            "Group means of the outcome (log scale for `log_*` metrics, minutes or dollars "
            "otherwise):"
        )
        st.dataframe(
            means[["metric", "pre_in", "post_in", "pre_out", "post_out"]],
            hide_index=True,
            column_config={
                "pre_in": st.column_config.NumberColumn("CBD before", format="%.3f"),
                "post_in": st.column_config.NumberColumn("CBD after", format="%.3f"),
                "pre_out": st.column_config.NumberColumn("Other before", format="%.3f"),
                "post_out": st.column_config.NumberColumn("Other after", format="%.3f"),
            },
        )
