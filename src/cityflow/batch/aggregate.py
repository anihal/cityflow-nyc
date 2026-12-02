"""Aggregate one month of clean trips to zone-hour demand (clean layer -> agg layer).

Run: python -m cityflow.batch.aggregate --service green --year 2024 --month 1
"""

from __future__ import annotations

import argparse
import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from cityflow.config import TLC_SERVICES, Settings, get_settings
from cityflow.runs import RunStats, write_run

# Same columns as the zone_hour_demand table in src/cityflow/db/schema.sql.
ZONE_HOUR_COLUMNS = [
    "zone_id",
    "hour_ts",
    "service",
    "pickups",
    "dropoffs",
    "avg_duration_min",
    "avg_fare",
    "cbd_fee_total",
]

JOB = "aggregate"


def zone_hour(clean: DataFrame) -> DataFrame:
    """Return one row per (zone_id, hour_ts, service) with pickup and dropoff counts.

    Pickups count by pu_zone and pickup hour. Dropoffs count by do_zone and dropoff hour.
    avg_duration_min, avg_fare and cbd_fee_total come from the pickups.
    """
    # hour_ts is New York wall-clock time truncated to the hour. The Spark session runs
    # in UTC and keeps the wall-clock value, so PostgreSQL stores it at UTC offset 0.
    pickups = clean.groupBy(
        F.col("pu_zone").alias("zone_id"),
        F.date_trunc("hour", "pickup_ts").alias("hour_ts"),
        "service",
    ).agg(
        F.count(F.lit(1)).alias("pickups"),
        F.avg("duration_min").alias("avg_duration_min"),
        F.avg("fare").alias("avg_fare"),
        F.sum("cbd_fee").alias("cbd_fee_total"),
    )
    dropoffs = clean.groupBy(
        F.col("do_zone").alias("zone_id"),
        F.date_trunc("hour", "dropoff_ts").alias("hour_ts"),
        "service",
    ).agg(F.count(F.lit(1)).alias("dropoffs"))
    joined = pickups.join(dropoffs, ["zone_id", "hour_ts", "service"], "full_outer")
    return joined.select(
        F.col("zone_id").cast("int").alias("zone_id"),
        "hour_ts",
        "service",
        F.coalesce("pickups", F.lit(0)).cast("int").alias("pickups"),
        F.coalesce("dropoffs", F.lit(0)).cast("int").alias("dropoffs"),
        F.col("avg_duration_min").cast("double").alias("avg_duration_min"),
        F.col("avg_fare").cast("double").alias("avg_fare"),
        F.coalesce("cbd_fee_total", F.lit(0.0)).cast("double").alias("cbd_fee_total"),
    )


def aggregate_month(
    spark: SparkSession, service: str, year: int, month: int, settings: Settings
) -> RunStats:
    """Aggregate one service-month of clean trips into agg/zone_hour and write run stats."""
    stats = RunStats(job=JOB)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    # Parquet TIMESTAMP_MICROS is UTC-adjusted, so pyarrow reads hour_ts with tz=UTC.
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    try:
        clean = spark.read.parquet(settings.lake("clean", "trips")).where(
            (F.col("service") == service) & (F.col("year") == year) & (F.col("month") == month)
        )
        # Keep only hours inside this month. A trip that ends after midnight on the last
        # day gives a dropoff row in the next month; we drop it so that each
        # (zone_id, hour_ts, service) key comes from one partition only.
        agg = (
            zone_hour(clean)
            .where((F.year("hour_ts") == year) & (F.month("hour_ts") == month))
            .withColumn("year", F.lit(year))
            .withColumn("month", F.lit(month))
            .cache()
        )
        try:
            stats.records_in = clean.count()
            stats.records_out = agg.count()
            # One month of zone-hours is small: write one file, not one per shuffle partition.
            (
                agg.coalesce(1)
                .write.mode("overwrite")
                .partitionBy("service", "year", "month")
                .parquet(settings.lake("agg", "zone_hour"))
            )
        finally:
            agg.unpersist()
    except Exception:
        stats.finish("failed")
        write_run(spark, settings.lake("_runs"), stats)
        raise
    stats.finish("success")
    write_run(spark, settings.lake("_runs"), stats)
    return stats


def main(argv: list[str] | None = None) -> RunStats:
    parser = argparse.ArgumentParser(description="Aggregate one month of clean trips by zone-hour.")
    parser.add_argument("--service", required=True, choices=sorted(TLC_SERVICES))
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--month", required=True, type=int, choices=range(1, 13))
    parser.add_argument(
        "--master", default=None, help="Spark master (default: SPARK_MASTER or local[*])"
    )
    args = parser.parse_args(argv)

    from cityflow.batch.spark import get_spark

    spark = get_spark(
        f"cityflow-aggregate-{args.service}-{args.year}-{args.month:02d}", args.master
    )
    stats = aggregate_month(spark, args.service, args.year, args.month, get_settings())
    row = stats.as_row()
    print(
        json.dumps(
            {"service": args.service, "year": args.year, "month": args.month, **row}, default=str
        )
    )
    return stats


if __name__ == "__main__":
    main()
