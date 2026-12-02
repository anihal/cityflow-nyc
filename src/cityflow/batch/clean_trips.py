"""Clean one month of TLC trip records (raw layer -> clean layer).

Run: python -m cityflow.batch.clean_trips --service yellow --year 2024 --month 1
"""

from __future__ import annotations

import argparse
import json

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from cityflow.config import TLC_SERVICES, Settings, get_settings

CLEAN_COLUMNS = [
    "service",
    "pickup_ts",
    "dropoff_ts",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_min",
    "fare",
    "tolls",
    "cbd_fee",
    "year",
    "month",
]

# Raw TLC column per clean field, per service (from the TLC data dictionaries).
# None means the service does not report the field. Lookup ignores case, because
# TLC spells some FHV columns differently by year (dropOff_datetime, PUlocationID).
RAW_COLUMNS: dict[str, dict[str, str | None]] = {
    "yellow": {
        "pickup_ts": "tpep_pickup_datetime",
        "dropoff_ts": "tpep_dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "trip_miles": "trip_distance",
        "fare": "fare_amount",
        "tolls": "tolls_amount",
        "cbd_fee": "cbd_congestion_fee",
        "total": "total_amount",
    },
    "green": {
        "pickup_ts": "lpep_pickup_datetime",
        "dropoff_ts": "lpep_dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "trip_miles": "trip_distance",
        "fare": "fare_amount",
        "tolls": "tolls_amount",
        "cbd_fee": "cbd_congestion_fee",
        "total": "total_amount",
    },
    "fhv": {
        "pickup_ts": "pickup_datetime",
        "dropoff_ts": "dropOff_datetime",
        "pu_zone": "PUlocationID",
        "do_zone": "DOlocationID",
        "trip_miles": None,
        "fare": None,
        "tolls": None,
        "cbd_fee": None,
        "total": None,
    },
    "fhvhv": {
        "pickup_ts": "pickup_datetime",
        "dropoff_ts": "dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "trip_miles": "trip_miles",
        "fare": "base_passenger_fare",
        "tolls": "tolls",
        "cbd_fee": "cbd_congestion_fee",
        "total": None,
    },
}

MIN_ZONE, MAX_ZONE = 1, 263  # 264/265 are "Unknown"/"Outside NYC"
MAX_DURATION_MIN = 240.0
MAX_TRIP_MILES = 200.0


def _col(df: DataFrame, name: str | None) -> Column | None:
    """Return the column whose name matches `name` ignoring case, or None."""
    if name is None:
        return None
    for actual in df.columns:
        if actual.lower() == name.lower():
            return F.col(f"`{actual}`")
    return None


def normalize(df: DataFrame, service: str) -> DataFrame:
    """Map raw TLC columns of one service to the clean trip schema."""
    if service not in RAW_COLUMNS:
        raise ValueError(f"unknown service {service!r}; expected one of {sorted(RAW_COLUMNS)}")
    mapping = RAW_COLUMNS[service]

    def required(field: str) -> Column:
        col = _col(df, mapping[field])
        if col is None:
            raise ValueError(f"{service}: raw column {mapping[field]!r} not found in {df.columns}")
        return col

    def optional(field: str, default: float | None) -> Column:
        col = _col(df, mapping[field])
        if col is None:
            return F.lit(default).cast("double")
        return col.cast("double")

    # fare < 0 with total > 0 is a real trip with an unknown fare (common in 2025 yellow data).
    # fare < 0 with total <= 0 (or no total) is a refund record: keep it negative so
    # apply_rules drops it.
    raw_fare, total = optional("fare", None), optional("total", None)
    fare = F.when((raw_fare < 0) & (total > 0), F.lit(None).cast("double")).otherwise(raw_fare)
    pickup = required("pickup_ts").cast("timestamp")
    dropoff = required("dropoff_ts").cast("timestamp")
    out = df.select(
        F.lit(service).alias("service"),
        pickup.alias("pickup_ts"),
        dropoff.alias("dropoff_ts"),
        required("pu_zone").cast("int").alias("pu_zone"),
        required("do_zone").cast("int").alias("do_zone"),
        optional("trip_miles", None).alias("trip_miles"),
        fare.alias("fare"),
        optional("tolls", None).alias("tolls"),
        F.coalesce(optional("cbd_fee", 0.0), F.lit(0.0)).alias("cbd_fee"),
    )
    duration = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0
    return (
        out.withColumn("duration_min", duration.cast("double"))
        .withColumn("year", F.year("pickup_ts"))
        .withColumn("month", F.month("pickup_ts"))
        .select(*CLEAN_COLUMNS)
    )


def apply_rules(df: DataFrame, year: int, month: int) -> DataFrame:
    """Drop rows that break a cleaning rule. Null miles/fare (fhv) are kept.

    A zero-duration trip that moved is kept with ``duration_min`` null.
    """
    zone_ok = F.col("pu_zone").between(MIN_ZONE, MAX_ZONE) & F.col("do_zone").between(
        MIN_ZONE, MAX_ZONE
    )
    # dropoff = pickup with miles > 0 is a real trip with an unknown duration: from 2025 one
    # yellow vendor reports every trip this way.
    no_duration = (F.col("duration_min") == 0) & (F.col("trip_miles") > 0)
    duration_ok = (
        (F.col("duration_min") > 0) & (F.col("duration_min") <= MAX_DURATION_MIN)
    ) | no_duration
    miles_ok = F.col("trip_miles").isNull() | F.col("trip_miles").between(0, MAX_TRIP_MILES)
    fare_ok = F.col("fare").isNull() | (F.col("fare") >= 0)
    month_ok = (F.year("pickup_ts") == year) & (F.month("pickup_ts") == month)
    # Null zone or duration makes the condition null, and filter() drops null.
    kept = df.filter(zone_ok & duration_ok & miles_ok & fare_ok & month_ok)
    duration = F.when(F.col("duration_min") == 0, F.lit(None).cast("double"))
    return kept.withColumn("duration_min", duration.otherwise(F.col("duration_min")))


def raw_path(settings: Settings, service: str, year: int, month: int) -> str:
    prefix = TLC_SERVICES[service]
    return settings.lake("raw", "tlc", service, f"{prefix}_{year:04d}-{month:02d}.parquet")


def clean_month(
    spark: SparkSession, service: str, year: int, month: int, settings: Settings
) -> dict:
    """Clean one service-month, write it to the clean layer, and return row counts.

    Also writes one ``pipeline_runs`` row (job ``clean_trips``) to ``_runs`` in the lake,
    with status ``failed`` when the job raises.
    """
    from cityflow.runs import RunStats, write_run

    stats = RunStats(job="clean_trips")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        raw = spark.read.parquet(raw_path(settings, service, year, month))
        clean = apply_rules(normalize(raw, service), year, month).cache()
        try:
            stats.records_in = raw.count()
            stats.records_out = clean.count()
            stats.records_dropped = stats.records_in - stats.records_out
            (
                clean.write.mode("overwrite")
                .partitionBy("service", "year", "month")
                .parquet(settings.lake("clean", "trips"))
            )
        finally:
            clean.unpersist()
    except Exception:
        write_run(spark, settings.lake("_runs"), stats.finish("failed"))
        raise
    write_run(spark, settings.lake("_runs"), stats.finish())
    return {
        "records_in": stats.records_in,
        "records_out": stats.records_out,
        "records_dropped": stats.records_dropped,
    }


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description="Clean one month of TLC trips.")
    parser.add_argument("--service", required=True, choices=sorted(TLC_SERVICES))
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--month", required=True, type=int, choices=range(1, 13))
    parser.add_argument(
        "--master", default=None, help="Spark master (default: SPARK_MASTER or local[*])"
    )
    args = parser.parse_args(argv)

    from cityflow.batch.spark import get_spark

    spark = get_spark(f"cityflow-clean-{args.service}-{args.year}-{args.month:02d}", args.master)
    stats = clean_month(spark, args.service, args.year, args.month, get_settings())
    print(json.dumps({"service": args.service, "year": args.year, "month": args.month, **stats}))
    return stats


if __name__ == "__main__":
    main()
