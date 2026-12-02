"""Weather and holiday effects on pickups and trip duration."""

from __future__ import annotations

import streamlit as st
from common import cached_query, page, require_rows

from cityflow.dashboard import analytics as an

page(
    "Weather and holidays",
    "How rain, snow and federal holidays change taxi and ride-hail pickups and trip times, "
    "compared with the same zone at the same hour of a normal week.",
)

raw = cached_query("SELECT factor, metric, estimate, std_error, n FROM weather_effects")
table = an.weather_table(raw)

if require_rows(table, "weather effects (weather_effects)"):
    pickups = table[table["metric"] == "log_pickups"]
    duration = table[table["metric"] == "avg_duration_min"]

    if not pickups.empty:
        cols = st.columns(len(pickups))
        for col, row in zip(cols, pickups.itertuples(), strict=True):
            col.metric(
                f"{row.factor_label}: pickups",
                f"{row.effect:+.1f}%",
            )
            col.caption(
                f"95% CI {row.effect_low:+.1f}% to {row.effect_high:+.1f}%"
                + ("" if row.significant else " (not distinguishable from 0)")
            )

    left, right = st.columns(2)
    with left:
        st.subheader("Pickups")
        if not pickups.empty:
            st.plotly_chart(an.effects_figure(pickups, label_col="factor_label"))
            st.caption(
                "Percent change in pickups per zone-hour, `exp(b) - 1` from a log model. "
                "Rain: at least 0.5 mm of rain in the hour, no snow."
            )
    with right:
        st.subheader("Trip duration")
        if not duration.empty:
            st.plotly_chart(an.effects_figure(duration, label_col="factor_label"))
            st.caption("Change in average trip minutes for trips starting in that zone-hour.")

    st.subheader("All estimates")
    st.dataframe(
        table[["factor_label", "outcome", "effect_text", "significant", "n"]],
        hide_index=True,
        column_config={
            "factor_label": "Condition",
            "outcome": "Outcome",
            "effect_text": "Effect (95% CI)",
            "significant": st.column_config.CheckboxColumn(
                "CI excludes 0", help="The 95% interval does not include zero."
            ),
            "n": st.column_config.NumberColumn("Zone-hours used", format="localized"),
        },
    )
    with st.expander("How to read these numbers"):
        st.markdown(
            """
- **Comparison:** each effect compares hours with the condition to hours without it, in the
  same zone, at the same hour of the week, in the same week. This removes each zone's daily
  and weekly rhythm, and season and trend.
- **95% CI:** standard errors are clustered by date, because rain and holidays hit every zone
  at once. If the interval includes 0, the data cannot rule out no effect.
- **Caveats:** these are associations, not controlled experiments. Weather is one hourly
  reading for the whole city. Snow and holidays are rare in the data (a few days), so their
  intervals are wide. Zones with under one pickup per hour on average are left out.
"""
        )
