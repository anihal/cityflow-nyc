"""Spark job: weather and subway context for one month (raw + ref -> agg).

Run: python -m cityflow.context.join_context --year 2024 --month 1 [--lake data]

Reads from the lake:
- ``raw/weather/central_park_*.csv`` (every year present) -> overwrites ``agg/weather_hourly``
- ``raw/mta_ridership/{YYYY}-{MM}.csv`` and ``ref/station_zone`` -> ``agg/subway_zone_hour``,
  partition (year, month), dynamic partition overwrite

Run stats count MTA ridership rows: records_out rows have a zone and fall in the month.
"""

from __future__ import annotations

import argparse
import dataclasses
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from cityflow.config import Settings, get_settings
from cityflow.context.subway import SUBWAY_COLUMNS, subway_zone_hour
from cityflow.context.weather import RAW_SCHEMA, weather_hourly
from cityflow.runs import RunStats, write_run

JOB = "join_context"


def join_month(spark: SparkSession, year: int, month: int, settings: Settings) -> RunStats:
    """Write ``agg/weather_hourly`` and one month of ``agg/subway_zone_hour``; return stats."""
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    stats = RunStats(job=JOB)
    try:
        raw_weather = spark.read.csv(
            settings.lake("raw", "weather", "central_park_*.csv"), header=True, schema=RAW_SCHEMA
        )
        weather = weather_hourly(spark, raw_weather)
        weather.coalesce(1).write.mode("overwrite").parquet(settings.lake("agg", "weather_hourly"))

        ridership = spark.read.csv(
            settings.lake("raw", "mta_ridership", f"{year:04d}-{month:02d}.csv"), header=True
        ).cache()
        station_zone = spark.read.parquet(settings.lake("ref", "station_zone"))
        subway = (
            subway_zone_hour(spark, ridership, station_zone)
            .withColumn("year", F.year("hour_ts"))
            .withColumn("month", F.month("hour_ts"))
            .where((F.col("year") == year) & (F.col("month") == month))
            .select(*SUBWAY_COLUMNS, "year", "month")
        )
        (
            subway.coalesce(4)
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(settings.lake("agg", "subway_zone_hour"))
        )

        stats.records_in = ridership.count()
        ts = F.to_timestamp("transit_timestamp")
        stats.records_out = (
            ridership.where((F.year(ts) == year) & (F.month(ts) == month))
            .join(station_zone.select("station_complex_id").distinct(), "station_complex_id")
            .count()
        )
        stats.records_dropped = stats.records_in - stats.records_out
        ridership.unpersist()
        stats.finish("success")
    except BaseException:
        stats.finish("failed")
        write_run(spark, settings.lake("_runs"), stats)
        raise
    write_run(spark, settings.lake("_runs"), stats)
    return stats


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description="Weather and subway context for one month.")
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--month", required=True, type=int, choices=range(1, 13))
    parser.add_argument("--lake", default=None, help="lake root (default: CITYFLOW_LAKE_URI)")
    parser.add_argument(
        "--master", default=None, help="Spark master (default: SPARK_MASTER or local[*])"
    )
    args = parser.parse_args(argv)

    from cityflow.batch.spark import get_spark

    settings = get_settings()
    if args.lake:
        settings = dataclasses.replace(settings, lake_uri=args.lake)
    spark = get_spark(f"cityflow-join-context-{args.year}-{args.month:02d}", args.master)
    stats = join_month(spark, args.year, args.month, settings)
    row = stats.as_row()
    summary = {k: row[k] for k in ("run_id", "records_in", "records_out", "records_dropped")}
    print(json.dumps({"year": args.year, "month": args.month, **summary}))
    return summary


if __name__ == "__main__":
    main()
