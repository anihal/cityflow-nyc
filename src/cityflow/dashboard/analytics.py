"""Data shaping and Plotly figures for the analytics pages (congestion, weather, forecast, live).

Pure functions: no Streamlit, no database connection. SQL builders return ``(sql, params)``
for ``cityflow.dashboard.db.query``; values always travel as parameters.

Effects: a coefficient ``b`` on a log metric reads as a relative change ``exp(b) - 1``. Its 95%
confidence interval is ``exp(b +- 1.96 se) - 1`` (the exact transform of the log-scale interval,
so it is not symmetric). Level metrics (minutes, dollars) keep ``b +- 1.96 se``.
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import plotly.graph_objects as go

from cityflow.config import CONGESTION_PRICING_START
from cityflow.dashboard.db import wall_clock

Z95 = 1.959963984540054
TOLL_START = pd.Timestamp(CONGESTION_PRICING_START)
SERVICES = ("yellow", "green", "fhvhv")
PLACEBO_SUFFIX = "_placebo"

CBD_COLOR = "#c0392b"
REST_COLOR = "#2c7fb8"
GBT_COLOR = "#e67e22"
BASELINE_COLOR = "#7f8c8d"
ACTUAL_COLOR = "#2c3e50"

# congestion_did metric prefix -> (label, unit). Longest prefix first when parsing.
DID_OUTCOMES = {
    "log_subway_entries": ("Subway entries", "%"),
    "avg_duration_min": ("Avg trip duration", "min"),
    "log_trips": ("Trips (pickups)", "%"),
    "avg_fare": ("Avg fare", "$"),
}
SERVICE_LABELS = {
    "yellow": "Yellow taxi",
    "green": "Green taxi",
    "fhvhv": "Uber/Lyft (FHVHV)",
    "all": "All services",
}
WEATHER_FACTORS = {"rain": "Rain hour", "snow": "Snow hour", "holiday": "Federal holiday"}
WEATHER_OUTCOMES = {
    "log_pickups": ("Pickups", "%"),
    "avg_duration_min": ("Avg trip duration", "min"),
}
MODEL_LABELS = {"gbt": "GBT model", "baseline_last_week": "Same hour last week"}
ANOMALY_METRICS = {"pickups": "Pickups", "avg_duration_min": "Avg trip minutes"}

EFFECT_COLUMNS = [
    "estimate",
    "std_error",
    "effect",
    "effect_low",
    "effect_high",
    "unit",
    "significant",
    "effect_text",
]


# ---------------------------------------------------------------- effect math


def normal_ci(estimate: float, std_error: float, z: float = Z95) -> tuple[float, float]:
    """Return the (low, high) normal confidence interval."""
    return estimate - z * std_error, estimate + z * std_error


def pct_ci(estimate: float, std_error: float, z: float = Z95) -> tuple[float, float, float]:
    """Return (low, point, high) relative change ``exp(.) - 1`` for a log-scale coefficient."""
    lo, hi = normal_ci(estimate, std_error, z)
    return math.expm1(lo), math.expm1(estimate), math.expm1(hi)


def _signed(value: float, unit: str) -> str:
    if unit == "%":
        return f"{value:+.1f}%"
    if unit == "$":
        return f"{'-' if value < 0 else '+'}${abs(value):.2f}"
    return f"{value:+.2f}"


def effect_text(effect: float, low: float, high: float, unit: str) -> str:
    """Return e.g. ``-9.5% (-13.0% to -5.9%)``, ``+$1.50 (+$0.52 to +$2.48)``, ``-0.40 min (...)``."""
    if any(pd.isna(v) for v in (effect, low, high)):
        return "n/a"
    head = _signed(effect, unit) + (" min" if unit == "min" else "")
    return f"{head} ({_signed(low, unit)} to {_signed(high, unit)})"


def _add_effects(df: pd.DataFrame, units: pd.Series) -> pd.DataFrame:
    """Add EFFECT_COLUMNS to rows with ``estimate`` and ``std_error``; ``%`` rows use exp(b)-1."""
    out = df.copy()
    out["unit"] = units.to_numpy()
    est = out["estimate"].astype(float)
    se = out["std_error"].astype(float)
    lo, hi = est - Z95 * se, est + Z95 * se
    pct = out["unit"] == "%"
    out["effect"] = np.where(pct, 100 * np.expm1(est), est)
    out["effect_low"] = np.where(pct, 100 * np.expm1(lo), lo)
    out["effect_high"] = np.where(pct, 100 * np.expm1(hi), hi)
    out["significant"] = (lo > 0) | (hi < 0)
    out["effect_text"] = [
        effect_text(e, lo_, hi_, u)
        for e, lo_, hi_, u in zip(
            out["effect"], out["effect_low"], out["effect_high"], out["unit"], strict=True
        )
    ]
    return out


# ---------------------------------------------------------------- congestion pricing


def parse_did_metric(metric: str) -> tuple[str, str | None, bool]:
    """Split a ``congestion_did`` metric name into (outcome prefix, service, is_placebo).

    ``log_trips_fhvhv_placebo`` -> ("log_trips", "fhvhv", True);
    ``log_subway_entries`` -> ("log_subway_entries", None, False).
    """
    placebo = metric.endswith(PLACEBO_SUFFIX)
    name = metric[: -len(PLACEBO_SUFFIX)] if placebo else metric
    for prefix in DID_OUTCOMES:
        if name == prefix:
            return prefix, None, placebo
        if name.startswith(prefix + "_"):
            return prefix, name[len(prefix) + 1 :], placebo
    raise ValueError(f"unknown congestion_did metric {metric!r}")


DID_COLUMNS = [
    "metric",
    "label",
    "outcome",
    "service",
    *EFFECT_COLUMNS,
    "pre_in",
    "pre_out",
    "post_in",
    "post_out",
    "placebo_effect_text",
    "pretrend",
]


def did_table(df: pd.DataFrame) -> pd.DataFrame:
    """Turn ``congestion_did`` rows into one row per main estimate, with effect and 95% CI.

    ``effect`` is percent for ``log_*`` metrics, minutes or dollars otherwise. Placebo rows
    (``<metric>_placebo``) become ``placebo_effect_text`` and ``pretrend`` on their main row:
    ``passes`` when the placebo CI covers 0, ``fails`` when it does not, ``not run`` without one.
    """
    if df.empty:
        return pd.DataFrame(columns=DID_COLUMNS)
    rows = df.copy()
    parsed = [parse_did_metric(m) for m in rows["metric"]]
    rows["prefix"] = [p[0] for p in parsed]
    rows["service_key"] = [p[1] for p in parsed]
    rows["placebo"] = [p[2] for p in parsed]
    rows["base_metric"] = rows["metric"].str.removesuffix(PLACEBO_SUFFIX)
    rows = _add_effects(rows, rows["prefix"].map(lambda p: DID_OUTCOMES[p][1]))

    main = rows[~rows["placebo"]].copy()
    plac = rows[rows["placebo"]].set_index("base_metric")
    main["placebo_effect_text"] = main["base_metric"].map(plac["effect_text"]).astype(object)
    main["placebo_effect_text"] = main["placebo_effect_text"].where(
        main["placebo_effect_text"].notna(), ""
    )
    sig = main["base_metric"].map(plac["significant"])
    main["pretrend"] = [
        "not run" if pd.isna(v) else ("fails" if bool(v) else "passes") for v in sig
    ]

    main["outcome"] = main["prefix"].map(lambda p: DID_OUTCOMES[p][0])
    main["service"] = [
        SERVICE_LABELS.get(k, k) if isinstance(k, str) else "Subway" for k in main["service_key"]
    ]
    main["label"] = main["outcome"] + " · " + main["service"]
    order_o = {p: i for i, p in enumerate(["log_trips", "avg_fare", "avg_duration_min"])}
    order_s = {s: i for i, s in enumerate(["all", *SERVICES])}
    main["_o"] = main["prefix"].map(order_o).fillna(len(order_o))
    main["_s"] = main["service_key"].map(order_s).fillna(len(order_s))
    main = main.sort_values(["_o", "_s"])
    return main[DID_COLUMNS].reset_index(drop=True)


CBD_WEEKLY_SQL = """
SELECT date_trunc('week', d.hour_ts AT TIME ZONE 'UTC') AS week_start,
       z.in_cbd,
       sum(d.pickups) AS pickups,
       count(DISTINCT d.hour_ts) AS hours
FROM zone_hour_demand d
JOIN zones z USING (zone_id)
WHERE d.service = ANY(%s)
  AND d.hour_ts >= %s::timestamp AT TIME ZONE 'UTC'
  AND d.hour_ts < %s::timestamp AT TIME ZONE 'UTC'
GROUP BY 1, 2
ORDER BY 1, 2
"""


def cbd_weekly_sql(start: str, end: str, services=SERVICES) -> tuple[str, tuple]:
    """Weekly pickups in and outside the CBD, ``start <= hour_ts < end`` (wall-clock dates).

    Columns: week_start (Monday), in_cbd, pickups, hours (distinct hours with any pickup).
    The ``hour_ts`` range uses the ``zone_hour_demand_hour_ts_idx`` index.
    """
    return CBD_WEEKLY_SQL, (list(services), start, end)


def _week_period(week_start: pd.Series, toll_start: pd.Timestamp) -> pd.Series:
    """``pre`` (week ends before the toll), ``post`` (starts on/after it), else ``toll week``."""
    week_end = week_start + pd.Timedelta(days=7)
    return pd.Series(
        np.where(
            week_end <= toll_start, "pre", np.where(week_start >= toll_start, "post", "toll week")
        ),
        index=week_start.index,
    )


TREND_COLUMNS = ["week_start", "in_cbd", "group", "pickups", "index", "period"]


def weekly_cbd_trend(
    df: pd.DataFrame, toll_start: pd.Timestamp = TOLL_START, min_hours: int = 168
) -> pd.DataFrame:
    """Shape ``cbd_weekly_sql`` rows: drop partial weeks, add period and an index.

    ``index`` is weekly pickups as a percent of the group's mean pre-toll week (100 = normal
    pre-toll week), so CBD and the rest of NYC share one axis. Without pre-toll weeks the base
    is the group's first week.
    """
    if df.empty:
        return pd.DataFrame(columns=TREND_COLUMNS)
    out = df[df["hours"] >= min_hours].copy()
    out["week_start"] = wall_clock(out["week_start"])
    out["in_cbd"] = out["in_cbd"].astype(bool)
    out["pickups"] = out["pickups"].astype(float)
    out["period"] = _week_period(out["week_start"], toll_start)
    out["group"] = np.where(out["in_cbd"], "CBD (toll zone)", "Rest of NYC")
    out = out.sort_values(["in_cbd", "week_start"])

    def _base(g: pd.DataFrame) -> float:
        pre = g.loc[g["period"] == "pre", "pickups"]
        return pre.mean() if len(pre) else g["pickups"].iloc[0]

    base = out.groupby("in_cbd")[["pickups", "period"]].apply(_base)
    out["index"] = 100 * out["pickups"] / out["in_cbd"].map(base)
    return out[TREND_COLUMNS].reset_index(drop=True)


def naive_did(trend: pd.DataFrame) -> dict | None:
    """Raw before/after comparison of mean weekly pickups, CBD vs. rest of NYC.

    Each post-toll week is compared with the same week a year earlier (52 weeks back) when
    those weeks are loaded, which removes most of the season; otherwise with every pre-toll
    week. Returns percent changes ``cbd_change_pct``, ``rest_change_pct``, ``gap_pct`` =
    (1 + cbd) / (1 + rest) - 1, week counts, and ``basis`` (``same weeks a year earlier`` or
    ``all pre-toll weeks``). None without both periods. No other controls: a quick read, not
    the DiD estimate.
    """
    if trend.empty:
        return None
    t = trend[trend["period"].isin(["pre", "post"])]
    weeks = t.drop_duplicates("week_start")
    post_weeks = set(weeks.loc[weeks["period"] == "post", "week_start"])
    pre_weeks = set(weeks.loc[weeks["period"] == "pre", "week_start"])
    if not post_weeks or not pre_weeks:
        return None
    pairs = {w: w - pd.Timedelta(weeks=52) for w in post_weeks}
    matched = {w: p for w, p in pairs.items() if p in pre_weeks}
    if matched:
        post_used, pre_used = set(matched), set(matched.values())
        basis = "same weeks a year earlier"
    else:
        post_used, pre_used = post_weeks, pre_weeks
        basis = "all pre-toll weeks"

    def _ratio(in_cbd: bool) -> float:
        g = t[t["in_cbd"] == in_cbd]
        post = g.loc[g["week_start"].isin(post_used), "pickups"]
        pre = g.loc[g["week_start"].isin(pre_used), "pickups"]
        return post.mean() / pre.mean() if len(post) and len(pre) else np.nan

    cbd, rest = _ratio(True), _ratio(False)
    if np.isnan(cbd) or np.isnan(rest):
        return None
    return {
        "cbd_change_pct": 100 * (cbd - 1),
        "rest_change_pct": 100 * (rest - 1),
        "gap_pct": 100 * (cbd / rest - 1),
        "pre_weeks": len(pre_used),
        "post_weeks": len(post_used),
        "basis": basis,
    }


def _toll_line(fig: go.Figure, toll_start: pd.Timestamp = TOLL_START) -> None:
    """Draw a dashed vertical line and label at the toll start (shape + annotation)."""
    fig.add_shape(
        type="line",
        x0=toll_start,
        x1=toll_start,
        xref="x",
        y0=0,
        y1=1,
        yref="paper",
        line={"dash": "dash", "color": "#555", "width": 1.5},
    )
    fig.add_annotation(
        x=toll_start,
        y=1,
        xref="x",
        yref="paper",
        text=f"Toll starts {toll_start:%Y-%m-%d}",
        showarrow=False,
        xanchor="left",
        yanchor="bottom",
    )


def cbd_trend_figure(trend: pd.DataFrame, value: str = "index") -> go.Figure:
    """Weekly lines for CBD and rest of NYC with the toll start marked.

    ``value`` is ``index`` (pre-toll mean = 100) or ``pickups``.
    """
    fig = go.Figure()
    for group, color in (("CBD (toll zone)", CBD_COLOR), ("Rest of NYC", REST_COLOR)):
        g = trend[trend["group"] == group]
        fig.add_trace(
            go.Scatter(
                x=g["week_start"],
                y=g[value],
                name=group,
                mode="lines+markers",
                line={"color": color},
                marker={"size": 4},
                customdata=g[["pickups"]],
                hovertemplate="Week of %{x|%Y-%m-%d}<br>%{y:.1f}"
                "<br>%{customdata[0]:,.0f} pickups<extra>" + group + "</extra>",
            )
        )
    _toll_line(fig)
    ytitle = "Weekly pickups (pre-toll avg = 100)" if value == "index" else "Weekly pickups"
    if value == "index":
        fig.add_hline(y=100, line={"color": "#bbb", "width": 1})
    fig.update_layout(
        yaxis_title=ytitle,
        xaxis_title="Week (Monday start)",
        legend={"orientation": "h", "y": -0.2},
        margin={"t": 40},
        hovermode="x unified",
    )
    return fig


def effects_figure(table: pd.DataFrame, label_col: str = "label", title: str = "") -> go.Figure:
    """Forest plot: one row per effect, point and 95% CI whisker, zero line.

    Pass rows that share one unit. Significant effects (CI excludes 0) are dark, others grey.
    """
    t = table.iloc[::-1]
    unit = t["unit"].iloc[0] if len(t) else ""
    suffix = {"%": "%", "min": " min", "$": " $"}.get(unit, "")
    colors = np.where(t["significant"].astype(bool), ACTUAL_COLOR, "#aaaaaa")
    fig = go.Figure(
        go.Scatter(
            x=t["effect"],
            y=t[label_col],
            mode="markers",
            marker={"size": 10, "color": colors},
            error_x={
                "type": "data",
                "symmetric": False,
                "array": t["effect_high"] - t["effect"],
                "arrayminus": t["effect"] - t["effect_low"],
                "color": "#555",
            },
            customdata=t[["effect_text"]],
            hovertemplate="%{y}: %{customdata[0]}<extra></extra>",
            showlegend=False,
        )
    )
    fig.add_vline(x=0, line={"color": "#999", "dash": "dot"})
    fig.update_layout(
        title=title or None,
        xaxis_title=f"Effect{suffix and ' (' + suffix.strip() + ')'} with 95% CI",
        margin={"t": 40 if title else 10, "l": 10},
        height=120 + 45 * len(t),
    )
    return fig


# ---------------------------------------------------------------- weather

WEATHER_COLUMNS = ["factor", "factor_label", "metric", "outcome", "n", *EFFECT_COLUMNS]


def weather_table(df: pd.DataFrame) -> pd.DataFrame:
    """Turn ``weather_effects`` rows into effects with 95% CIs (percent for ``log_pickups``)."""
    if df.empty:
        return pd.DataFrame(columns=WEATHER_COLUMNS)
    rows = df.copy()
    units = rows["metric"].map(lambda m: WEATHER_OUTCOMES.get(m, (m, "min"))[1])
    rows = _add_effects(rows, units)
    rows["factor_label"] = rows["factor"].map(lambda f: WEATHER_FACTORS.get(f, f))
    rows["outcome"] = rows["metric"].map(lambda m: WEATHER_OUTCOMES.get(m, (m, ""))[0])
    order_f = {f: i for i, f in enumerate(WEATHER_FACTORS)}
    order_m = {m: i for i, m in enumerate(WEATHER_OUTCOMES)}
    rows = rows.assign(
        _m=rows["metric"].map(order_m).fillna(99), _f=rows["factor"].map(order_f).fillna(99)
    ).sort_values(["_m", "_f"])
    return rows[WEATHER_COLUMNS].reset_index(drop=True)


# ---------------------------------------------------------------- forecast

FORECAST_METRICS_SQL = "SELECT model, horizon_h, eval_start, mae, mape FROM forecast_metrics"
FORECAST_RANGE_SQL = (
    "SELECT min(target_hour) AS first_hour, max(target_hour) AS last_hour "
    "FROM forecasts WHERE zone_id = %s"
)
FORECAST_SERIES_SQL = """
SELECT target_hour, model, predicted, actual
FROM forecasts
WHERE zone_id = %s AND horizon_h = %s
  AND target_hour >= %s::timestamp AT TIME ZONE 'UTC'
  AND target_hour < %s::timestamp AT TIME ZONE 'UTC'
ORDER BY target_hour, model
"""
ZONES_SQL = "SELECT zone_id, zone, borough, in_cbd FROM zones ORDER BY zone_id"

METRIC_TABLE_COLUMNS = [
    "horizon_h",
    "mae_gbt",
    "mae_baseline",
    "mae_improvement_pct",
    "mape_gbt",
    "mape_baseline",
    "mape_improvement_pct",
]


def latest_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Keep ``forecast_metrics`` rows of the latest ``eval_start`` (the newest run)."""
    if df.empty:
        return df
    return df[df["eval_start"] == df["eval_start"].max()]


def forecast_metric_table(df: pd.DataFrame) -> pd.DataFrame:
    """One row per horizon: MAE and MAPE for GBT and the last-week baseline, and improvement.

    ``*_improvement_pct`` = 100 * (1 - gbt / baseline): the share of the baseline's error the
    model removes. MAPE stays a fraction here (0.25 = 25%). Uses the latest ``eval_start``.
    """
    if df.empty:
        return pd.DataFrame(columns=METRIC_TABLE_COLUMNS)
    m = latest_metrics(df)
    wide = m.pivot_table(index="horizon_h", columns="model", values=["mae", "mape"])
    out = pd.DataFrame(index=wide.index)
    for metric in ("mae", "mape"):
        for model, short in (("gbt", "gbt"), ("baseline_last_week", "baseline")):
            col = (metric, model)
            out[f"{metric}_{short}"] = wide[col] if col in wide.columns else np.nan
        base = out[f"{metric}_baseline"].replace(0, np.nan)
        out[f"{metric}_improvement_pct"] = 100 * (1 - out[f"{metric}_gbt"] / base)
    out = out.reset_index().sort_values("horizon_h")
    out["horizon_h"] = out["horizon_h"].astype(int)
    return out[METRIC_TABLE_COLUMNS].reset_index(drop=True)


def forecast_mae_figure(df: pd.DataFrame) -> go.Figure:
    """Grouped bars: MAE by horizon for each model (latest run)."""
    m = latest_metrics(df)
    fig = go.Figure()
    for model, color in (("baseline_last_week", BASELINE_COLOR), ("gbt", GBT_COLOR)):
        g = m[m["model"] == model].sort_values("horizon_h")
        fig.add_trace(
            go.Bar(
                x=[f"{h} h ahead" for h in g["horizon_h"]],
                y=g["mae"],
                name=MODEL_LABELS.get(model, model),
                marker_color=color,
                hovertemplate="%{x}: %{y:.2f} pickups<extra>%{fullData.name}</extra>",
            )
        )
    fig.update_layout(
        barmode="group",
        yaxis_title="Mean absolute error (pickups per zone-hour)",
        legend={"orientation": "h", "y": -0.2},
        margin={"t": 10},
    )
    return fig


def week_starts(first: pd.Timestamp, last: pd.Timestamp) -> list[pd.Timestamp]:
    """Mondays (00:00) from the week holding `first` to the week holding `last`."""
    first, last = (wall_clock(pd.Series([t])).iloc[0] for t in (first, last))
    start = (first - pd.Timedelta(days=first.day_of_week)).normalize()
    return list(pd.date_range(start, last, freq="7D"))


def forecast_series_sql(zone_id: int, horizon: int, week_start: pd.Timestamp) -> tuple[str, tuple]:
    """Forecast rows of one zone and horizon for the week from `week_start` (wall clock)."""
    week_start = pd.Timestamp(week_start)
    return FORECAST_SERIES_SQL, (
        int(zone_id),
        int(horizon),
        week_start,
        week_start + pd.Timedelta(days=7),
    )


def forecast_series_figure(df: pd.DataFrame) -> go.Figure:
    """Actual pickups and each model's prediction per hour (wall-clock time)."""
    d = df.assign(target_hour=wall_clock(df["target_hour"])).sort_values("target_hour")
    actual = d.drop_duplicates("target_hour")
    fig = go.Figure(
        go.Scatter(
            x=actual["target_hour"],
            y=actual["actual"],
            name="Actual",
            mode="lines",
            line={"color": ACTUAL_COLOR, "width": 2.5},
        )
    )
    for model, color, dash in (
        ("gbt", GBT_COLOR, "solid"),
        ("baseline_last_week", BASELINE_COLOR, "dot"),
    ):
        g = d[d["model"] == model]
        if g.empty:
            continue
        fig.add_trace(
            go.Scatter(
                x=g["target_hour"],
                y=g["predicted"],
                name=MODEL_LABELS[model],
                mode="lines",
                line={"color": color, "dash": dash},
            )
        )
    fig.update_layout(
        yaxis_title="Pickups per hour",
        xaxis_title="Hour (New York time)",
        hovermode="x unified",
        legend={"orientation": "h", "y": -0.2},
        margin={"t": 10},
    )
    return fig


# ---------------------------------------------------------------- live stream

STREAM_STATUS_SQL = """
SELECT count(*) AS windows,
       count(DISTINCT zone_id) AS zones,
       max(window_start) AS last_window,
       max(updated_at) AS last_update
FROM stream_zone_15min
"""
_STREAM_SINCE = "(SELECT max(window_start) FROM stream_zone_15min) - make_interval(hours => %s)"
STREAM_SERIES_SQL = f"""
SELECT window_start, sum(pickups) AS pickups, count(*) AS zones
FROM stream_zone_15min
WHERE window_start > {_STREAM_SINCE}
GROUP BY 1
ORDER BY 1
"""
BUSIEST_ZONES_SQL = f"""
SELECT s.zone_id, z.zone, z.borough, sum(s.pickups) AS pickups,
       sum(s.avg_duration_min * s.pickups) / nullif(sum(s.pickups), 0) AS avg_duration_min
FROM stream_zone_15min s
LEFT JOIN zones z USING (zone_id)
WHERE s.window_start > {_STREAM_SINCE}
GROUP BY 1, 2, 3
ORDER BY pickups DESC
LIMIT %s
"""
RECENT_ANOMALIES_SQL = f"""
SELECT a.zone_id, z.zone, z.borough, a.window_start, a.metric, a.value, a.expected, a.z_score
FROM anomalies a
LEFT JOIN zones z USING (zone_id)
WHERE a.window_start > {_STREAM_SINCE}
ORDER BY a.window_start DESC, abs(a.z_score) DESC
LIMIT %s
"""
# demand_baseline holds 15-minute window stats per hour_of_week (Monday 00:00 = 0).
ZONE_STREAM_SQL = f"""
SELECT s.window_start, s.pickups, s.avg_duration_min, b.mean_pickups, b.std_pickups
FROM stream_zone_15min s
LEFT JOIN demand_baseline b
  ON b.zone_id = s.zone_id
 AND b.hour_of_week = (extract(isodow FROM s.window_start AT TIME ZONE 'UTC')::int - 1) * 24
                      + extract(hour FROM s.window_start AT TIME ZONE 'UTC')::int
WHERE s.window_start > {_STREAM_SINCE}
  AND s.zone_id = %s
ORDER BY s.window_start
"""


def stream_series_sql(hours: int) -> tuple[str, tuple]:
    """City-wide pickups per 15-minute window in the last `hours` of stream time."""
    return STREAM_SERIES_SQL, (int(hours),)


def busiest_zones_sql(hours: int, limit: int = 15) -> tuple[str, tuple]:
    """Zones with the most pickups in the last `hours` of stream time."""
    return BUSIEST_ZONES_SQL, (int(hours), int(limit))


def recent_anomalies_sql(hours: int, limit: int = 200) -> tuple[str, tuple]:
    """Anomalies in the last `hours` of stream time, newest first."""
    return RECENT_ANOMALIES_SQL, (int(hours), int(limit))


def zone_stream_sql(zone_id: int, hours: int) -> tuple[str, tuple]:
    """One zone's stream windows with its baseline mean and std for that hour of week."""
    return ZONE_STREAM_SQL, (int(hours), int(zone_id))


ANOMALY_COLUMNS = [
    "window_start",
    "zone_id",
    "zone",
    "borough",
    "metric",
    "metric_label",
    "direction",
    "value",
    "expected",
    "vs_expected_pct",
    "z_score",
]


def anomaly_table(df: pd.DataFrame) -> pd.DataFrame:
    """Shape anomaly rows: wall-clock window, spike/drop, metric label, percent vs. expected."""
    if df.empty:
        return pd.DataFrame(columns=ANOMALY_COLUMNS)
    out = df.copy()
    out["window_start"] = wall_clock(out["window_start"])
    out["direction"] = np.where(out["z_score"] > 0, "spike", "drop")
    out["metric_label"] = out["metric"].map(lambda m: ANOMALY_METRICS.get(m, m))
    expected = out["expected"].astype(float).replace(0, np.nan)
    out["vs_expected_pct"] = 100 * (out["value"].astype(float) / expected - 1)
    for col in ("zone", "borough"):
        if col not in out:
            out[col] = None
    return out[ANOMALY_COLUMNS].reset_index(drop=True)


def stream_series_figure(series: pd.DataFrame, anomalies: pd.DataFrame | None = None) -> go.Figure:
    """City-wide pickups per 15 minutes; markers on windows with flagged pickup anomalies."""
    s = series.assign(window_start=wall_clock(series["window_start"]))
    fig = go.Figure(
        go.Scatter(
            x=s["window_start"],
            y=s["pickups"],
            name="Pickups (all zones)",
            mode="lines",
            line={"color": ACTUAL_COLOR},
            customdata=s[["zones"]],
            hovertemplate="%{x|%Y-%m-%d %H:%M}<br>%{y:,} pickups in %{customdata[0]} zones"
            "<extra></extra>",
        )
    )
    if anomalies is not None and not anomalies.empty:
        a = anomalies[anomalies["metric"] == "pickups"]
        for direction, color in (("spike", CBD_COLOR), ("drop", REST_COLOR)):
            n = a[a["direction"] == direction].groupby("window_start").size().rename("n")
            pts = s.merge(n, left_on="window_start", right_index=True)
            if pts.empty:
                continue
            fig.add_trace(
                go.Scatter(
                    x=pts["window_start"],
                    y=pts["pickups"],
                    mode="markers",
                    name=f"Zones with a pickup {direction}",
                    marker={"color": color, "size": 6 + 2 * np.sqrt(pts["n"]), "opacity": 0.8},
                    customdata=pts[["n"]],
                    hovertemplate="%{x|%H:%M}: %{customdata[0]} zone(s) flagged<extra></extra>",
                )
            )
    fig.update_layout(
        yaxis_title="Pickups per 15 minutes",
        xaxis_title="Window start (New York time)",
        legend={"orientation": "h", "y": -0.25},
        margin={"t": 10},
    )
    return fig


def zone_stream_figure(df: pd.DataFrame, band_sd: float = 3.0) -> go.Figure:
    """One zone's pickups per window against its usual level (baseline mean +- `band_sd` sd)."""
    d = df.assign(window_start=wall_clock(df["window_start"]))
    mean = d["mean_pickups"].astype(float)
    sd = d["std_pickups"].astype(float)
    upper = mean + band_sd * sd
    lower = (mean - band_sd * sd).clip(lower=0)
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=d["window_start"],
            y=lower,
            name="Expected - 3 sd",
            mode="lines",
            line={"width": 0},
            showlegend=False,
            hoverinfo="skip",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=d["window_start"],
            y=upper,
            name="Expected + 3 sd",
            mode="lines",
            line={"width": 0},
            fill="tonexty",
            fillcolor="rgba(44,127,184,0.15)",
            hoverinfo="skip",
            showlegend=True,
        )
    )
    fig.add_trace(
        go.Scatter(
            x=d["window_start"],
            y=mean,
            name="Expected (same hour, usual week)",
            mode="lines",
            line={"color": REST_COLOR, "dash": "dot"},
        )
    )
    fig.add_trace(
        go.Scatter(
            x=d["window_start"],
            y=d["pickups"],
            name="Observed",
            mode="lines+markers",
            line={"color": ACTUAL_COLOR},
            marker={"size": 4},
        )
    )
    fig.update_layout(
        yaxis_title="Pickups per 15 minutes",
        xaxis_title="Window start (New York time)",
        hovermode="x unified",
        legend={"orientation": "h", "y": -0.25},
        margin={"t": 10},
    )
    return fig


def freshness_seconds(updated_at, now: pd.Timestamp) -> int | None:
    """Whole seconds between the last stream write (``updated_at``, real UTC) and `now`."""
    if updated_at is None or pd.isna(updated_at):
        return None
    return int((pd.Timestamp(now) - pd.Timestamp(updated_at)).total_seconds())


def age_text(seconds: int | None) -> str:
    """Return a short age: ``45 s ago``, ``12 min ago``, ``5.4 h ago``, ``3 days ago``."""
    if seconds is None:
        return "n/a"
    if seconds < 120:
        return f"{seconds} s ago"
    if seconds < 2 * 3600:
        return f"{seconds // 60} min ago"
    if seconds < 2 * 86400:
        return f"{seconds / 3600:.1f} h ago"
    return f"{seconds // 86400} days ago"
