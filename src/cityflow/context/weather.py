"""Hourly Central Park weather in Spark (raw CSV -> ``agg/weather_hourly``)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

WEATHER_COLUMNS = ["hour_ts", "temp_c", "precip_mm", "snow_mm"]
RAW_SCHEMA = "ts string, temp_c double, precip_mm double, snow_mm double"


def weather_hourly(spark: SparkSession, raw: DataFrame) -> DataFrame:
    """Return one row per hour: mean ``temp_c``, summed ``precip_mm`` and ``snow_mm``.

    `raw` has the ingest columns ``ts, temp_c, precip_mm, snow_mm``.
    """
    # hour_ts: New York wall-clock time truncated to the hour. The session runs in UTC, so
    # the naive wall-clock value stays unchanged and lands in timestamptz at UTC offset 0.
    hour_ts = F.date_trunc("hour", F.to_timestamp(F.col("ts").cast("string")))
    return (
        raw.withColumn("hour_ts", hour_ts)
        .where(F.col("hour_ts").isNotNull())
        .groupBy("hour_ts")
        .agg(
            F.avg(F.col("temp_c").cast("double")).alias("temp_c"),
            F.sum(F.col("precip_mm").cast("double")).alias("precip_mm"),
            F.sum(F.col("snow_mm").cast("double")).alias("snow_mm"),
        )
        .select(*WEATHER_COLUMNS)
    )
