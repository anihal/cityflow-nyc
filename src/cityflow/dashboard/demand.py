"""Demand queries, data shaping and Plotly figures for the Overview, Demand map and Trends pages.

SQL builders return ``(sql, params)``. Every user choice (dates, services, area) goes into
``params``; only whitelisted column names reach the SQL text. Aggregation happens in Postgres.

Stored ``hour_ts`` is New York wall-clock time at UTC offset 0, so ``hour_ts AT TIME ZONE
'UTC'`` gives the local clock reading and date bounds are UTC midnights.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

# Default demand: pickups summed over these services (shared Sprint 4 contract).
DEMAND_SERVICES = ("yellow", "green", "fhvhv")
SERVICE_LABELS = {
    "yellow": "Yellow taxi",
    "green": "Green taxi",
    "fhvhv": "Uber / Lyft (HVFHV)",
}
SERVICE_COLORS = {"yellow": "#E8A317", "green": "#2E8B57", "fhvhv": "#4C6EF5"}

ALL_NYC = "All NYC"
CBD = "Manhattan CBD"
NON_CBD = "Outside CBD"
# Area name -> (whitelisted zones column, value passed as a param). None = no filter.
AREAS: dict[str, tuple[str, object] | None] = {
    ALL_NYC: None,
    CBD: ("in_cbd", True),
    NON_CBD: ("in_cbd", False),
    "Manhattan": ("borough", "Manhattan"),
    "Brooklyn": ("borough", "Brooklyn"),
    "Queens": ("borough", "Queens"),
    "Bronx": ("borough", "Bronx"),
    "Staten Island": ("borough", "Staten Island"),
}
CBD_COLORS = {CBD: "#D6336C", NON_CBD: "#868E96"}

WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]  # ISO dow 1..7
LOCAL_TS = "(d.hour_ts AT TIME ZONE 'UTC')"  # wall-clock reading of the stored hour

SqlQuery = tuple[str, tuple]


# --- Parameter checks ----------------------------------------------------------------------


def check_services(services: Sequence[str]) -> list[str]:
    """Return ``services`` as a list; raise ValueError when empty or unknown."""
    services = list(services)
    if not services:
        raise ValueError("choose at least one service")
    if bad := sorted(set(services) - set(DEMAND_SERVICES)):
        raise ValueError(f"unknown service {bad}; choose from {list(DEMAND_SERVICES)}")
    return services


def date_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    """Return ``[start 00:00, end + 1 day 00:00)`` as UTC datetimes (``end`` is inclusive)."""
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    lo = datetime.combine(start, time(), tzinfo=UTC)
    return lo, datetime.combine(end + timedelta(days=1), time(), tzinfo=UTC)


def _area_filter(area: str) -> tuple[str, str, tuple]:
    """Return (join SQL, where SQL, params) for an area name from ``AREAS``."""
    if area not in AREAS:
        raise ValueError(f"unknown area {area!r}; choose from {list(AREAS)}")
    spec = AREAS[area]
    if spec is None:
        return "", "", ()
    column, value = spec
    return " JOIN zones z ON z.zone_id = d.zone_id", f" AND z.{column} = %s", (value,)


def _range_where(start: date, end: date, services: Sequence[str]) -> tuple[str, tuple]:
    lo, hi = date_bounds(start, end)
    where = "d.hour_ts >= %s AND d.hour_ts < %s AND d.service = ANY(%s)"
    return where, (lo, hi, check_services(services))


# --- SQL builders --------------------------------------------------------------------------


def data_range_sql() -> SqlQuery:
    """First and last loaded hour (uses the ``hour_ts`` index)."""
    return "SELECT min(hour_ts) AS first_hour, max(hour_ts) AS last_hour FROM zone_hour_demand", ()


def zone_totals_sql(start: date, end: date, services: Sequence[str]) -> SqlQuery:
    """Pickups and drop-offs per zone; zones without trips have NULL totals."""
    where, params = _range_where(start, end, services)
    sql = f"""
        SELECT z.zone_id, z.zone, z.borough, z.in_cbd,
               t.pickups, t.dropoffs
        FROM zones z
        LEFT JOIN (
            SELECT d.zone_id, sum(d.pickups)::bigint AS pickups,
                   sum(d.dropoffs)::bigint AS dropoffs
            FROM zone_hour_demand d
            WHERE {where}
            GROUP BY d.zone_id
        ) t ON t.zone_id = z.zone_id
        ORDER BY z.zone_id
    """
    return sql, params


def hour_dow_sql(start: date, end: date, services: Sequence[str], area: str = ALL_NYC) -> SqlQuery:
    """Pickups by ISO day of week (1 = Monday) and hour of day."""
    where, params = _range_where(start, end, services)
    join, area_where, area_params = _area_filter(area)
    sql = f"""
        SELECT extract(isodow FROM {LOCAL_TS})::int AS dow,
               extract(hour FROM {LOCAL_TS})::int AS hour,
               sum(d.pickups)::bigint AS pickups
        FROM zone_hour_demand d{join}
        WHERE {where}{area_where}
        GROUP BY 1, 2
    """
    return sql, params + area_params


def daily_sql(start: date, end: date, services: Sequence[str], area: str = ALL_NYC) -> SqlQuery:
    """Pickups per local day and service."""
    where, params = _range_where(start, end, services)
    join, area_where, area_params = _area_filter(area)
    sql = f"""
        SELECT {LOCAL_TS}::date AS day, d.service, sum(d.pickups)::bigint AS pickups
        FROM zone_hour_demand d{join}
        WHERE {where}{area_where}
        GROUP BY 1, 2
        ORDER BY 1, 2
    """
    return sql, params + area_params


def cbd_daily_sql(start: date, end: date, services: Sequence[str]) -> SqlQuery:
    """Pickups per local day inside vs. outside the Manhattan CBD."""
    where, params = _range_where(start, end, services)
    sql = f"""
        SELECT {LOCAL_TS}::date AS day, z.in_cbd, sum(d.pickups)::bigint AS pickups
        FROM zone_hour_demand d JOIN zones z ON z.zone_id = d.zone_id
        WHERE {where}
        GROUP BY 1, 2
        ORDER BY 1, 2
    """
    return sql, params


def monthly_by_service_sql(
    services: Sequence[str] = DEMAND_SERVICES, area: str = ALL_NYC
) -> SqlQuery:
    """Pickups per local calendar month and service, over every loaded month."""
    join, area_where, area_params = _area_filter(area)
    sql = f"""
        SELECT date_trunc('month', {LOCAL_TS})::date AS month, d.service,
               sum(d.pickups)::bigint AS pickups
        FROM zone_hour_demand d{join}
        WHERE d.service = ANY(%s){area_where}
        GROUP BY 1, 2
        ORDER BY 1, 2
    """
    return sql, (check_services(services), *area_params)


# --- Shapers -------------------------------------------------------------------------------


def human_count(n: float) -> str:
    """Format a count for a KPI tile: 1234 -> '1,234', 361_157_629 -> '361.2 M'."""
    n = float(n)
    for size, suffix in ((1e9, "B"), (1e6, "M")):
        if abs(n) >= size:
            return f"{n / size:,.1f} {suffix}"
    return f"{n:,.0f}"


def last_full_month(first_hour: pd.Timestamp, last_hour: pd.Timestamp) -> tuple[date, date]:
    """Return (first day, last day) of the last complete month between two loaded hours.

    A month is complete when its last hour (23:00 on the last day) is loaded. With no complete
    month, return the loaded range itself.
    """
    first_hour, last_hour = pd.Timestamp(first_hour), pd.Timestamp(last_hour)
    month_start = last_hour.normalize().replace(day=1)
    next_month = month_start + pd.offsets.MonthBegin(1)
    if last_hour + pd.Timedelta(hours=1) < next_month:
        next_month, month_start = month_start, month_start - pd.offsets.MonthBegin(1)
    if month_start < first_hour.normalize():
        return first_hour.date(), last_hour.date()
    return month_start.date(), (next_month - pd.Timedelta(days=1)).date()


def shape_zone_totals(df: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    """Fill missing totals with 0, add per-day pickups, share of the total and rank."""
    out = df.copy()
    for col in ("pickups", "dropoffs"):
        out[col] = pd.to_numeric(out[col]).fillna(0).astype("int64")
    days = (end - start).days + 1
    out["pickups_per_day"] = out["pickups"] / days
    out["dropoffs_per_day"] = out["dropoffs"] / days
    total = out["pickups"].sum()
    out["share_pct"] = 100 * out["pickups"] / total if total else 0.0
    out["in_cbd"] = out["in_cbd"].astype(bool)
    out = out.sort_values(["pickups", "zone_id"], ascending=[False, True], ignore_index=True)
    out["rank"] = np.arange(1, len(out) + 1)
    return out


def _weekday_counts(start: date, end: date) -> pd.Series:
    """Number of each ISO weekday (1..7) in ``[start, end]``."""
    days = pd.date_range(start, end, freq="D")
    return pd.Series(days.isocalendar().day.to_numpy()).value_counts()


def hour_dow_matrix(df: pd.DataFrame, start: date, end: date) -> pd.DataFrame:
    """Average pickups per hour slot: rows Mon..Sun, columns hour 0..23.

    Totals are divided by how many of that weekday fall in the range. A weekday that is not in
    the range is NaN.
    """
    sums = (
        df.pivot_table(index="dow", columns="hour", values="pickups", aggfunc="sum")
        .reindex(index=range(1, 8), columns=range(24))
        .fillna(0)
        .astype(float)
    )
    counts = _weekday_counts(start, end).reindex(range(1, 8))
    matrix = sums.div(counts, axis=0)
    matrix.index = WEEKDAYS
    matrix.columns = list(range(24))
    matrix.columns.name = "hour"
    return matrix


def _ordered_services(columns) -> list[str]:
    return [s for s in DEMAND_SERVICES if s in columns]


def daily_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Pivot (day, service, pickups) to one column per service plus ``total``."""
    wide = df.pivot_table(index="day", columns="service", values="pickups", aggfunc="sum")
    wide = wide[_ordered_services(wide.columns)].fillna(0).astype("int64")
    wide.index = pd.to_datetime(wide.index)
    wide.index.name = "day"
    wide.columns.name = None
    wide["total"] = wide.sum(axis=1)
    return wide


def monthly_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Pivot (month, service, pickups) to one column per service, months ascending."""
    wide = df.pivot_table(index="month", columns="service", values="pickups", aggfunc="sum")
    wide = wide[_ordered_services(wide.columns)].fillna(0).astype("int64").sort_index()
    wide.index = pd.to_datetime(wide.index)
    wide.index.name = "month"
    wide.columns.name = None
    return wide


def cbd_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Pivot (day, in_cbd, pickups) to columns ``Manhattan CBD`` and ``Outside CBD``."""
    tmp = df.assign(area=np.where(df["in_cbd"].astype(bool), CBD, NON_CBD))
    wide = tmp.pivot_table(index="day", columns="area", values="pickups", aggfunc="sum")
    wide = wide.reindex(columns=[CBD, NON_CBD]).fillna(0).astype(float)
    wide.index = pd.to_datetime(wide.index)
    wide.index.name = "day"
    wide.columns.name = None
    return wide


def index_to_baseline(frame: pd.DataFrame, before: date, fallback_days: int = 28) -> pd.DataFrame:
    """Scale each column so its mean before ``before`` is 100.

    With no rows before ``before``, use the first ``fallback_days`` rows as the baseline.
    """
    pre = frame[frame.index < pd.Timestamp(before)]
    if pre.empty:
        pre = frame.iloc[:fallback_days]
    return 100 * frame / pre.mean()


# --- Figures -------------------------------------------------------------------------------

MAP_CENTER = {"lat": 40.705, "lon": -73.94}


def zone_choropleth(
    zones: pd.DataFrame,
    geojson: dict,
    value: str = "pickups_per_day",
    value_label: str = "Pickups per day",
    log_color: bool = True,
) -> go.Figure:
    """Zone map coloured by ``value``; CBD zones get a dark outline.

    With ``log_color``, the colour is log10 of the value (demand spans 4 orders of magnitude)
    and the colour bar shows real values.
    """
    raw = zones[value].astype(float)
    color = np.log10(raw.clip(lower=0.1)) if log_color else raw
    hover = (
        "<b>%{customdata[0]}</b> (zone %{location})<br>%{customdata[1]}%{customdata[4]}<br>"
        + value_label
        + ": %{customdata[2]:,.0f}<br>Share of selection: %{customdata[3]:.2f}%<extra></extra>"
    )
    custom = np.column_stack(
        [
            zones["zone"],
            zones["borough"],
            raw,
            zones["share_pct"],
            np.where(zones["in_cbd"], " · CBD", ""),
        ]
    )
    colorbar = {"title": {"text": value_label}}
    if log_color and len(color):
        lo, hi = int(np.floor(color.min())), int(np.ceil(color.max()))
        ticks = list(range(max(lo, -1), hi + 1))
        colorbar |= {"tickvals": ticks, "ticktext": [f"{10.0**t:,.10g}" for t in ticks]}

    fig = go.Figure(
        go.Choroplethmap(
            geojson=geojson,
            locations=zones["zone_id"],
            z=color,
            customdata=custom,
            hovertemplate=hover,
            colorscale="Viridis",
            marker={"opacity": 0.75, "line": {"width": 0.4, "color": "white"}},
            colorbar=colorbar,
        )
    )
    cbd_ids = zones.loc[zones["in_cbd"], "zone_id"]
    fig.add_trace(
        go.Choroplethmap(
            geojson=geojson,
            locations=cbd_ids,
            z=np.zeros(len(cbd_ids)),
            colorscale=[[0, "rgba(0,0,0,0)"], [1, "rgba(0,0,0,0)"]],
            showscale=False,
            marker={"line": {"width": 2.2, "color": "#D6336C"}},
            hoverinfo="skip",
            name="Manhattan CBD",
        )
    )
    fig.update_layout(
        map={"style": "carto-positron", "center": MAP_CENTER, "zoom": 9.4},
        margin={"l": 0, "r": 0, "t": 0, "b": 0},
        height=640,
    )
    return fig


def top_zones_bar(
    zones: pd.DataFrame,
    n: int = 15,
    value: str = "pickups_per_day",
    value_label: str = "Pickups per day",
) -> go.Figure:
    """Horizontal bars of the ``n`` busiest zones by ``value``; CBD zones in the CBD colour."""
    top = zones.nlargest(n, value).iloc[::-1]
    top = top.assign(
        area=np.where(top["in_cbd"], CBD, NON_CBD),
        label=top["zone"] + " (" + top["borough"] + ")",
    )
    fig = px.bar(
        top,
        x=value,
        y="label",
        color="area",
        color_discrete_map=CBD_COLORS,
        orientation="h",
        labels={
            value: value_label,
            "label": "",
            "area": "",
            "share_pct": "Share (%)",
            "pickups": "Pickups",
        },
        hover_data={"share_pct": ":.2f", "pickups": ":,", "area": False},
    )
    fig.update_layout(
        height=max(300, 26 * len(top) + 80),
        margin={"l": 0, "r": 0, "t": 30, "b": 0},
        legend={"orientation": "h", "y": 1.02, "yanchor": "bottom"},
        yaxis={"categoryorder": "array", "categoryarray": list(top["label"])},
    )
    return fig


def hour_dow_heatmap(matrix: pd.DataFrame, title: str | None = None) -> go.Figure:
    """Heat map of average pickups per hour slot by weekday."""
    fig = go.Figure(
        go.Heatmap(
            z=matrix.to_numpy(),
            x=[f"{h:02d}:00" for h in matrix.columns],
            y=list(matrix.index),
            colorscale="Viridis",
            colorbar={"title": {"text": "Avg pickups<br>per hour"}},
            hovertemplate="%{y} %{x}<br>%{z:,.0f} pickups per hour<extra></extra>",
        )
    )
    fig.update_layout(
        title=title,
        xaxis_title="Hour of day (New York time)",
        yaxis={"title": "", "autorange": "reversed"},
        height=360,
        margin={"l": 0, "r": 0, "t": 40 if title else 10, "b": 0},
    )
    return fig


def _service_name(col: str) -> str:
    return SERVICE_LABELS.get(col, "All selected services" if col == "total" else col)


def daily_lines(frame: pd.DataFrame, rolling_days: int = 7, show_total: bool = True) -> go.Figure:
    """Daily pickups per service (thin) with a centred rolling mean (thick)."""
    fig = go.Figure()
    cols = [c for c in frame.columns if c != "total" or show_total]
    for col in cols:
        color = SERVICE_COLORS.get(col, "#343A40")
        name = _service_name(col)
        fig.add_scatter(
            x=frame.index,
            y=frame[col],
            name=f"{name} (daily)",
            mode="lines",
            line={"width": 0.8, "color": color},
            opacity=0.35,
            legendgroup=col,
            showlegend=False,
            hovertemplate=f"{name}<br>%{{x|%a %d %b %Y}}: %{{y:,.0f}}<extra></extra>",
        )
        if rolling_days > 1:
            smooth = frame[col].rolling(rolling_days, center=True, min_periods=1).mean()
            fig.add_scatter(
                x=frame.index,
                y=smooth,
                name=name,
                mode="lines",
                line={"width": 2.4, "color": color},
                legendgroup=col,
                hovertemplate=(
                    f"{name}, {rolling_days}-day mean<br>%{{x|%d %b %Y}}: %{{y:,.0f}}"
                    "<extra></extra>"
                ),
            )
    fig.update_layout(
        xaxis_title="Date (New York time)",
        yaxis_title="Pickups per day",
        hovermode="x unified",
        height=420,
        margin={"l": 0, "r": 0, "t": 30, "b": 0},
        legend={"orientation": "h", "y": 1.02, "yanchor": "bottom"},
    )
    return fig


def monthly_bars(frame: pd.DataFrame) -> go.Figure:
    """Stacked monthly pickups by service."""
    fig = go.Figure()
    for col in frame.columns:
        fig.add_bar(
            x=frame.index,
            y=frame[col],
            name=_service_name(col),
            marker_color=SERVICE_COLORS.get(col),
            hovertemplate=f"{_service_name(col)}<br>%{{x|%b %Y}}: %{{y:,.0f}}<extra></extra>",
        )
    fig.update_layout(
        barmode="stack",
        xaxis={"title": "Month", "dtick": "M1", "tickformat": "%b\n%Y"},
        yaxis_title="Pickups per month",
        height=400,
        margin={"l": 0, "r": 0, "t": 30, "b": 0},
        legend={"orientation": "h", "y": 1.02, "yanchor": "bottom"},
    )
    return fig


def cbd_lines(
    frame: pd.DataFrame,
    mark: date | None = None,
    mark_label: str = "Congestion pricing starts",
    rolling_days: int = 7,
    y_title: str = "Pickups per day",
) -> go.Figure:
    """CBD vs. non-CBD daily series as rolling means, with an optional vertical marker."""
    fig = go.Figure()
    for col in frame.columns:
        smooth = frame[col].rolling(rolling_days, center=True, min_periods=1).mean()
        fig.add_scatter(
            x=frame.index,
            y=smooth,
            name=col,
            mode="lines",
            line={"width": 2.4, "color": CBD_COLORS.get(col)},
            hovertemplate=f"{col}<br>%{{x|%d %b %Y}}: %{{y:,.1f}}<extra></extra>",
        )
    if mark is not None and len(frame) and frame.index.min() <= pd.Timestamp(mark):
        x = pd.Timestamp(mark)
        fig.add_shape(
            type="line",
            x0=x,
            x1=x,
            y0=0,
            y1=1,
            yref="paper",
            line={"dash": "dash", "color": "#495057", "width": 1.5},
        )
        fig.add_annotation(
            x=x,
            y=1,
            yref="paper",
            text=mark_label,
            showarrow=False,
            xanchor="left",
            yanchor="bottom",
            font={"size": 11},
        )
    fig.update_layout(
        xaxis_title="Date (New York time)",
        yaxis_title=f"{y_title} ({rolling_days}-day mean)" if rolling_days > 1 else y_title,
        hovermode="x unified",
        height=400,
        margin={"l": 0, "r": 0, "t": 40, "b": 0},
        legend={"orientation": "h", "y": 1.08, "yanchor": "bottom"},
    )
    return fig
