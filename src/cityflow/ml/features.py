"""Forecast feature table: one row per (zone_id, hour_ts) on the dense zone x hour grid.

Inputs come from the lake: ``agg/zone_hour`` (demand), ``agg/weather_hourly`` and
``agg/subway_zone_hour``. Holidays come from ``cityflow.context.holidays`` (pure Python).
The forecast job writes the table to ``agg/features/`` partitioned by year, month.

Lags and labels use row offsets in a window per zone ordered by hour. This is correct only
on the dense grid (every zone has every hour), so always build demand with ``dense_demand``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from cityflow.context.holidays import holiday_rows

N_ZONES = 263
WEEK_H = 168
HORIZONS = (1, 2, 3)

# Model inputs known at forecast time t. The forecast job adds base_h<h> for horizon h.
FEATURE_COLUMNS = [
    "zone_id",
    "pickups",
    "lag_1h",
    "lag_2h",
    "lag_3h",
    "lag_1w",
    "hour",
    "dow",
    "hour_of_week",
    "is_holiday",
    "temp_c",
    "precip_mm",
    "snow_mm",
    "subway_lag_1h",
]
LABEL_COLUMNS = [f"y_h{h}" for h in HORIZONS]
BASE_COLUMNS = [f"base_h{h}" for h in HORIZONS]


def hour_grid(spark: SparkSession, start: str, end: str) -> DataFrame:
    """Return every hour in [start, end) as column ``hour_ts`` (wall-clock, UTC session)."""
    return spark.range(1).select(
        F.explode(
            F.sequence(
                F.to_timestamp(F.lit(start)),
                F.to_timestamp(F.lit(end)) - F.expr("INTERVAL 1 HOUR"),
                F.expr("INTERVAL 1 HOUR"),
            )
        ).alias("hour_ts")
    )


def dense_demand(spark: SparkSession, zone_hour: DataFrame, start: str, end: str) -> DataFrame:
    """Return (zone_id, hour_ts, pickups) for zones 1-263 x every hour in [start, end).

    Pickups add up over services. A zone-hour with no rows has 0 pickups.
    """
    lo, hi = F.to_timestamp(F.lit(start)), F.to_timestamp(F.lit(end))
    totals = (
        zone_hour.where((F.col("hour_ts") >= lo) & (F.col("hour_ts") < hi))
        .groupBy("zone_id", "hour_ts")
        .agg(F.sum("pickups").alias("pickups"))
    )
    zones = spark.range(1, N_ZONES + 1).select(F.col("id").cast("int").alias("zone_id"))
    grid = zones.crossJoin(hour_grid(spark, start, end))
    return grid.join(totals, ["zone_id", "hour_ts"], "left").select(
        "zone_id",
        "hour_ts",
        F.coalesce(F.col("pickups"), F.lit(0)).cast("int").alias("pickups"),
    )


def holiday_frame(spark: SparkSession, years: list[int]) -> DataFrame:
    """Return US federal holidays (actual and observed days) as columns ``date``, ``name``."""
    return spark.createDataFrame(holiday_rows(years), "date date, name string")


def build_features(
    demand: DataFrame, weather: DataFrame, subway: DataFrame, holidays: DataFrame
) -> DataFrame:
    """Return the feature table: features, labels y_h1..3 and baselines base_h1..3.

    - ``lag_kh``: pickups k hours before hour_ts; ``lag_1w``: 168 hours before.
    - ``y_hN``: pickups at hour_ts + N hours (label).
    - ``base_hN``: pickups at hour_ts + N - 168 hours (the target hour last week).
    - ``dow``: 0 = Monday; ``hour_of_week``: 0-167, Monday 00:00 = 0.
    - ``subway_lag_1h``: subway entries in the zone one hour earlier (0 when no data).
    Lags at the start and labels at the end of the range are null.
    """
    w = Window.partitionBy("zone_id").orderBy("hour_ts")
    hol = holidays.select(F.col("date").alias("_hdate")).distinct().withColumn("_hol", F.lit(1))
    sub = subway.groupBy("zone_id", "hour_ts").agg(F.sum("entries").alias("_entries"))
    wx = weather.select("hour_ts", "temp_c", "precip_mm", "snow_mm")

    df = (
        demand.select("zone_id", "hour_ts", "pickups")
        .join(wx, "hour_ts", "left")
        .join(sub, ["zone_id", "hour_ts"], "left")
        .join(F.broadcast(hol), F.to_date("hour_ts") == F.col("_hdate"), "left")
    )
    # Spark dayofweek: 1 = Sunday ... 7 = Saturday. Shift so Monday = 0.
    dow = ((F.dayofweek("hour_ts") + 5) % 7).cast("int")
    cols = [
        "zone_id",
        "hour_ts",
        "pickups",
        *[F.lag("pickups", k).over(w).alias(f"lag_{k}h") for k in (1, 2, 3)],
        F.lag("pickups", WEEK_H).over(w).alias("lag_1w"),
        F.hour("hour_ts").alias("hour"),
        dow.alias("dow"),
        (dow * 24 + F.hour("hour_ts")).alias("hour_of_week"),
        F.coalesce(F.col("_hol"), F.lit(0)).cast("int").alias("is_holiday"),
        "temp_c",
        "precip_mm",
        "snow_mm",
        F.lag(F.coalesce(F.col("_entries"), F.lit(0)), 1)
        .over(w)
        .cast("double")
        .alias("subway_lag_1h"),
        *[F.lead("pickups", h).over(w).alias(f"y_h{h}") for h in HORIZONS],
        *[F.lag("pickups", WEEK_H - h).over(w).alias(f"base_h{h}") for h in HORIZONS],
    ]
    return df.select(*cols)
