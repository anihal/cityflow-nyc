"""Demand forecast: GBT model vs. the same-hour-last-week baseline, and predicted vs. actual."""

from __future__ import annotations

import pandas as pd
import streamlit as st
from common import cached_query, page, require_rows

from cityflow.dashboard import analytics as an
from cityflow.dashboard.db import wall_clock

page(
    "Demand forecast",
    "How well the model predicts pickups per zone 1 to 3 hours ahead, compared with the "
    "simple rule 'same hour last week'.",
)

# ---------------------------------------------------------------- accuracy
st.subheader("Accuracy on the test period")
metrics_raw = cached_query(an.FORECAST_METRICS_SQL)
metrics = an.forecast_metric_table(metrics_raw)
if require_rows(metrics, "forecast metrics (forecast_metrics)"):
    eval_start = wall_clock(an.latest_metrics(metrics_raw)["eval_start"]).iloc[0]
    cols = st.columns(len(metrics))
    for col, row in zip(cols, metrics.itertuples(), strict=True):
        col.metric(
            f"{row.horizon_h} h ahead: model error",
            f"{row.mae_gbt:.2f} pickups",
            delta=None
            if pd.isna(row.mae_improvement_pct)
            else f"{-row.mae_improvement_pct:+.1f}% vs. last week",
            delta_color="inverse",
            help="Mean absolute error per zone-hour. The delta is the change in error against "
            "the same-hour-last-week baseline; negative is better.",
        )
    st.caption(
        f"Test period starts {eval_start:%Y-%m-%d} (model trained on earlier hours only). "
        "Error is the average gap between predicted and actual pickups for one zone in one "
        "hour, over every zone and hour."
    )
    left, right = st.columns([3, 2])
    with left:
        st.plotly_chart(an.forecast_mae_figure(metrics_raw))
    with right:
        show = metrics.copy()
        for c in ("mape_gbt", "mape_baseline"):
            show[c] = 100 * show[c]
        st.dataframe(
            show,
            hide_index=True,
            column_config={
                "horizon_h": st.column_config.NumberColumn("Hours ahead", format="%d"),
                "mae_gbt": st.column_config.NumberColumn("MAE model", format="%.2f"),
                "mae_baseline": st.column_config.NumberColumn("MAE last week", format="%.2f"),
                "mae_improvement_pct": st.column_config.NumberColumn(
                    "MAE cut", format="%.1f%%", help="Share of the baseline's error removed."
                ),
                "mape_gbt": st.column_config.NumberColumn("MAPE model", format="%.1f%%"),
                "mape_baseline": st.column_config.NumberColumn("MAPE last week", format="%.1f%%"),
                "mape_improvement_pct": st.column_config.NumberColumn("MAPE cut", format="%.1f%%"),
            },
        )
        st.caption(
            "MAE: mean absolute error in pickups. MAPE: mean absolute percent error, only on "
            "zone-hours with at least one pickup (quiet zones make it large). 'Cut' is "
            "1 - model / baseline."
        )

# ---------------------------------------------------------------- one zone
st.subheader("Predicted vs. actual for one zone")
zones = cached_query(an.ZONES_SQL)
if require_rows(zones, "taxi zones (zones)"):
    labels = {int(r.zone_id): f"{r.zone_id} · {r.zone} ({r.borough})" for r in zones.itertuples()}
    ids = list(labels)
    c1, c2, c3 = st.columns([3, 1, 2])
    zone_id = c1.selectbox(
        "Zone", ids, index=ids.index(161) if 161 in ids else 0, format_func=labels.get
    )
    horizon = c2.radio("Hours ahead", [1, 2, 3], horizontal=True)
    rng = cached_query(an.FORECAST_RANGE_SQL, (int(zone_id),)).dropna()
    if require_rows(rng, "forecasts for this zone (forecasts)"):
        weeks = an.week_starts(rng["first_hour"].iloc[0], rng["last_hour"].iloc[0])
        week = c3.selectbox(
            "Week", weeks, index=0, format_func=lambda w: f"Week of {w:%Y-%m-%d} (Mon)"
        )
        sql, params = an.forecast_series_sql(zone_id, horizon, week)
        series = cached_query(sql, params)
        if require_rows(series, "forecasts for this zone and week (forecasts)"):
            st.plotly_chart(an.forecast_series_figure(series))
            gbt = series[series["model"] == "gbt"]
            base = series[series["model"] == "baseline_last_week"]
            mae_g = (gbt["predicted"] - gbt["actual"]).abs().mean()
            mae_b = (base["predicted"] - base["actual"]).abs().mean()
            st.caption(
                f"This zone and week: model error {mae_g:.1f} pickups per hour vs. "
                f"{mae_b:.1f} for the same-hour-last-week rule. Each point is the forecast "
                f"made {horizon} hour(s) before that hour, from data known at that time."
            )
