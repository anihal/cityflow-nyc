"""Weather and holiday effects on demand and travel time, on zone-hours.

Model, per metric::

    metric ~ rain + snow + holiday + C(zone_id):C(hour_of_week) + C(week)

- Demand is total pickups over SERVICES per zone-hour on the dense grid (a missing zone-hour
  has 0 pickups). Metrics: ``log_pickups`` = log(pickups + 1), and ``avg_duration_min``
  (trip-weighted over services, zone-hours with at least one pickup).
- rain = precip_mm >= 0.5 and no snow; snow = snow_mm > 0; holiday = US federal holiday date
  (``cityflow.context.holidays``), observed days included.
- Zone x hour-of-week effects remove each zone's weekly profile; week effects remove season and
  trend. They are 263 x 168 + weeks levels, so they are absorbed by a within-transformation
  (``cityflow.analysis.fe``) instead of dummy columns; this runs on a laptop.
- Standard errors are clustered by date: rain, snow and holidays hit all zones in the same
  hours, so errors of zone-hours on the same day are correlated.
- Zones with a mean below ``MIN_MEAN_PICKUPS`` (1 pickup per hour) are dropped; their log
  metric is mostly 0. Observations are unweighted zone-hours.
- Only months where every service is loaded are used, and only hours with a weather row.

CLI: ``python -m cityflow.analysis.weather_effects`` reads PostgreSQL, writes
``weather_effects`` (factor, metric, estimate, std_error, n).
"""

from __future__ import annotations

import argparse

import numpy as np
import pandas as pd

from cityflow.analysis.fe import fe_ols
from cityflow.analysis.panel import SERVICE_LIST_SQL, complete_months, read_frame
from cityflow.context.holidays import holiday_table
from cityflow.runs import RunStats

FACTORS = ["rain", "snow", "holiday"]
METRICS = ("log_pickups", "avg_duration_min")
RAIN_MIN_MM = 0.5
MIN_MEAN_PICKUPS = 1.0
TABLE = "weather_effects"
COLUMNS = ["factor", "metric", "estimate", "std_error", "n"]

# hour_ts is New York wall-clock time at UTC offset 0 (Sprint 2 time-zone note).
DEMAND_SQL = f"""
SELECT zone_id,
       hour_ts AT TIME ZONE 'UTC' AS hour_ts,
       sum(pickups) AS pickups,
       sum(avg_duration_min * pickups) / nullif(sum(pickups) FILTER (
           WHERE avg_duration_min IS NOT NULL), 0) AS avg_duration_min
FROM zone_hour_demand
WHERE service IN ({SERVICE_LIST_SQL})
GROUP BY 1, 2
"""

MONTHS_SQL = f"""
SELECT DISTINCT date_trunc('month', hour_ts AT TIME ZONE 'UTC') AS month, service
FROM zone_hour_demand
WHERE service IN ({SERVICE_LIST_SQL})
"""

WEATHER_SQL = """
SELECT hour_ts AT TIME ZONE 'UTC' AS hour_ts, precip_mm, snow_mm FROM weather_hourly
"""

ZONES_SQL = "SELECT zone_id FROM zones"


def build_zone_hours(demand: pd.DataFrame, weather: pd.DataFrame, zones, hours) -> pd.DataFrame:
    """Return the dense zone x hour frame with pickups, avg_duration_min, rain, snow, holiday.

    `hours` is the hour grid; hours without a weather row are dropped.
    """
    hours = pd.DatetimeIndex(pd.to_datetime(hours)).unique().sort_values()
    grid = pd.MultiIndex.from_product(
        [sorted(zones), hours], names=["zone_id", "hour_ts"]
    ).to_frame(index=False)
    demand = demand.assign(hour_ts=pd.to_datetime(demand["hour_ts"]))
    zh = grid.merge(demand, on=["zone_id", "hour_ts"], how="left")
    zh["pickups"] = zh["pickups"].fillna(0).astype(int)

    weather = weather.assign(hour_ts=pd.to_datetime(weather["hour_ts"]))
    zh = zh.merge(weather, on="hour_ts", how="inner")
    zh["snow"] = zh["snow_mm"].fillna(0) > 0
    zh["rain"] = (zh["precip_mm"].fillna(0) >= RAIN_MIN_MM) & ~zh["snow"]
    years = sorted(set(hours.year)) or [2024]
    holidays = set(pd.to_datetime(holiday_table(years)["date"]))
    zh["holiday"] = zh["hour_ts"].dt.normalize().isin(holidays)
    return zh[["zone_id", "hour_ts", "pickups", "avg_duration_min", *FACTORS]]


def fit(zone_hours: pd.DataFrame, min_mean_pickups: float = MIN_MEAN_PICKUPS) -> pd.DataFrame:
    """Estimate the effects of FACTORS on each metric. Columns: COLUMNS."""
    zh = zone_hours
    zone_mean = zh.groupby("zone_id")["pickups"].mean()
    zh = zh[zh["zone_id"].isin(zone_mean.index[zone_mean >= min_mean_pickups])].copy()
    ts = zh["hour_ts"]
    zh["hour_of_week"] = ts.dt.day_of_week * 24 + ts.dt.hour  # Monday 00:00 = 0
    zh["date"] = ts.dt.normalize()
    zh["week"] = zh["date"] - pd.to_timedelta(ts.dt.day_of_week, unit="D")
    for f in FACTORS:
        zh[f] = zh[f].astype(float)
    zh["log_pickups"] = np.log1p(zh["pickups"].astype(float))

    rows = []
    for metric in METRICS:
        df = zh.dropna(subset=[metric])
        if metric == "avg_duration_min":
            df = df[df["pickups"] > 0]
        # A factor that never occurs (no snow in the loaded months) cannot be estimated.
        factors = [f for f in FACTORS if df[f].nunique() > 1]
        if df.empty or not factors:
            continue
        res = fe_ols(df, metric, factors, [["zone_id", "hour_of_week"], "week"], cluster="date")
        rows += [(f, metric, res.params[f], res.std_errors[f], res.n_obs) for f in factors]
    return pd.DataFrame(rows, columns=COLUMNS)


def load_zone_hours(conn) -> pd.DataFrame:
    """Read demand, weather and zones from `conn` and return `build_zone_hours` output."""
    months_df = read_frame(conn, MONTHS_SQL)
    months = sorted(complete_months(months_df, "month"))
    if not months:
        return build_zone_hours(
            pd.DataFrame(columns=["zone_id", "hour_ts", "pickups", "avg_duration_min"]),
            pd.DataFrame(columns=["hour_ts", "precip_mm", "snow_mm"]),
            [],
            [],
        )
    starts = [pd.Timestamp(y, m, 1) for y, m in months]
    hours = pd.DatetimeIndex(
        np.concatenate(
            [
                pd.date_range(s, s + pd.offsets.MonthBegin(1), freq="h", inclusive="left")
                for s in starts
            ]
        )
    )
    zones = read_frame(conn, ZONES_SQL)["zone_id"].tolist()
    return build_zone_hours(
        read_frame(conn, DEMAND_SQL), read_frame(conn, WEATHER_SQL), zones, hours
    )


def estimate(conn, min_mean_pickups: float = MIN_MEAN_PICKUPS) -> pd.DataFrame:
    """Estimate weather and holiday effects from PostgreSQL. Columns: COLUMNS."""
    return fit(load_zone_hours(conn), min_mean_pickups)


def run(conn, min_mean_pickups: float = MIN_MEAN_PICKUPS, write: bool = True) -> pd.DataFrame:
    """Estimate, print and write ``weather_effects``. The caller commits."""
    from cityflow.db.writer import upsert_rows

    stats = RunStats(job="weather_effects")
    zh = load_zone_hours(conn)
    stats.records_in = len(zh)
    if len(zh):
        print(
            f"zone-hours: {len(zh)} rows, {zh['zone_id'].nunique()} zones, "
            f"{zh['hour_ts'].min()} .. {zh['hour_ts'].max()}; hours with rain "
            f"{zh.loc[zh.rain, 'hour_ts'].nunique()}, snow {zh.loc[zh.snow, 'hour_ts'].nunique()}, "
            f"holiday {zh.loc[zh.holiday, 'hour_ts'].nunique()}"
        )
    out = fit(zh, min_mean_pickups)
    print(out.to_string(index=False, float_format=lambda v: f"{v:.4f}"))
    if write:
        rows = [
            {
                **r,
                "n": int(r["n"]),
                "estimate": float(r["estimate"]),
                "std_error": float(r["std_error"]),
            }
            for r in out.to_dict("records")
        ]
        stats.records_out = upsert_rows(conn, TABLE, rows, ["factor", "metric"])
        upsert_rows(conn, "pipeline_runs", [stats.finish().as_row()], ["run_id"])
        print(f"{stats.records_out} rows upserted into {TABLE}")
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Weather and holiday effects on demand.")
    parser.add_argument("--min-mean-pickups", type=float, default=MIN_MEAN_PICKUPS)
    parser.add_argument("--dry-run", action="store_true", help="estimate and print, no writes")
    args = parser.parse_args(argv)

    from cityflow.db import connect

    with connect() as conn:
        out = run(conn, args.min_mean_pickups, write=not args.dry_run)
    return len(out)


if __name__ == "__main__":
    main()
