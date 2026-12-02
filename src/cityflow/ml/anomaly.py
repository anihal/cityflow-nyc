"""Demand anomaly baseline (batch, Dataproc) and z-score rule (batch and stream).

Baseline: 15-minute yellow pickup counts per zone from ``clean/trips`` (yellow is the service
the demo replay streams), on a dense grid of zones 1-263 x windows. Per (zone_id, hour_of_week)
it keeps the mean and sample std of the window counts and of the window average duration.
Output: ``agg/demand_baseline/``, loaded into PostgreSQL ``demand_baseline`` by
``python -m cityflow.db.load demand_baseline``.

Rule (roadmap): a window is an anomaly when its value is more than ``z`` standard deviations
from the zone x hour-of-week mean, and that mean is at least ``min_expected``.

Run on Dataproc:
    make submit JOB=cityflow.ml.anomaly ARGS="--start 2024-01 --end 2025-06"
"""

from __future__ import annotations

import argparse
import json

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from cityflow.config import Settings, get_settings
from cityflow.runs import RunStats, write_run

JOB = "anomaly_baseline"
SERVICE = "yellow"
WINDOW = "15 minutes"
N_ZONES = 263

# Same columns as the demand_baseline and anomalies tables in src/cityflow/db/schema.sql.
BASELINE_COLUMNS = [
    "zone_id",
    "hour_of_week",
    "mean_pickups",
    "std_pickups",
    "mean_duration",
    "std_duration",
]
ANOMALY_COLUMNS = ["zone_id", "window_start", "metric", "value", "expected", "z_score"]

# metric name -> (window column, baseline mean column, baseline std column)
METRICS = {
    "pickups": ("pickups", "mean_pickups", "std_pickups"),
    "avg_duration_min": ("avg_duration_min", "mean_duration", "std_duration"),
}


def hour_of_week(ts: Column) -> Column:
    """Return 0-167 with Monday 00:00 = 0. ``ts`` is New York wall-clock time (UTC session)."""
    # dayofweek: Sunday = 1 ... Saturday = 7, so (dayofweek + 5) % 7 gives Monday = 0.
    return (((F.dayofweek(ts) + 5) % 7) * 24 + F.hour(ts)).cast("int")


def window_counts(clean_trips: DataFrame) -> DataFrame:
    """Return 15-minute yellow pickup counts per zone, dense over zones x windows.

    Columns: zone_id, window_start, pickups, avg_duration_min. The window list is every
    15-minute window with at least one yellow pickup in any zone. A month of yellow trips
    has a pickup in every window, and a month missing from the input does not become a block
    of zeros. A zone without pickups in a window gets pickups 0 and avg_duration_min null.
    """
    trips = clean_trips.where(F.col("service") == SERVICE)
    counts = trips.groupBy(
        F.col("pu_zone").cast("int").alias("zone_id"),
        F.window("pickup_ts", WINDOW).start.alias("window_start"),
    ).agg(
        F.count(F.lit(1)).alias("pickups"),
        F.avg("duration_min").alias("avg_duration_min"),
    )
    windows = counts.select("window_start").distinct()
    zones = trips.sparkSession.range(1, N_ZONES + 1).select(
        F.col("id").cast("int").alias("zone_id")
    )
    return (
        zones.crossJoin(windows)
        .join(counts, ["zone_id", "window_start"], "left")
        .select(
            "zone_id",
            "window_start",
            F.coalesce("pickups", F.lit(0)).cast("int").alias("pickups"),
            F.col("avg_duration_min").cast("double").alias("avg_duration_min"),
        )
    )


def baseline(counts: DataFrame) -> DataFrame:
    """Return per (zone_id, hour_of_week) mean and sample std of 15-minute windows.

    Duration stats skip windows without pickups (null avg_duration_min). The std is null when
    fewer than two windows count; ``score`` never flags against a null or zero std.
    """
    return (
        counts.groupBy("zone_id", hour_of_week(F.col("window_start")).alias("hour_of_week"))
        .agg(
            F.avg("pickups").alias("mean_pickups"),
            F.stddev_samp("pickups").alias("std_pickups"),
            F.avg("avg_duration_min").alias("mean_duration"),
            F.stddev_samp("avg_duration_min").alias("std_duration"),
        )
        .select(
            *[
                F.col(c).cast("double") if c.startswith(("mean", "std")) else F.col(c)
                for c in BASELINE_COLUMNS
            ]
        )
    )


def score(
    windows: DataFrame, baseline: DataFrame, z: float = 3.0, min_expected: float = 1.0
) -> DataFrame:
    """Return ``anomalies`` rows for windows more than ``z`` std from the baseline mean.

    ``windows`` has zone_id, window_start, pickups, avg_duration_min. One row per flagged
    (zone_id, window_start, metric); metrics ``pickups`` and ``avg_duration_min``. A zone
    without a baseline row, a null value, a null or zero std, or an expected value below
    ``min_expected`` never gives a row.
    """
    joined = windows.withColumn("hour_of_week", hour_of_week(F.col("window_start"))).join(
        F.broadcast(baseline), ["zone_id", "hour_of_week"]
    )
    parts = []
    for metric, (value_col, mean_col, std_col) in METRICS.items():
        value = F.col(value_col).cast("double")
        std = F.col(std_col)
        parts.append(
            joined.select(
                F.col("zone_id").cast("int").alias("zone_id"),
                "window_start",
                F.lit(metric).alias("metric"),
                value.alias("value"),
                F.col(mean_col).cast("double").alias("expected"),
                F.when(std > 0, (value - F.col(mean_col)) / std).alias("z_score"),
            ).where(
                F.col("value").isNotNull()
                & (F.col("expected") >= min_expected)
                & (F.abs("z_score") > z)
            )
        )
    return parts[0].unionByName(parts[1])


def _month_key(value: str) -> int:
    """Return YYYYMM as an int from ``YYYY-MM``."""
    year, month = value.split("-")
    return int(year) * 100 + int(month)


def build_baseline(spark: SparkSession, start: str, end: str, settings: Settings) -> RunStats:
    """Build ``agg/demand_baseline`` from yellow clean trips of months start..end (YYYY-MM)."""
    stats = RunStats(job=JOB)
    try:
        lo, hi = _month_key(start), _month_key(end)
        trips = spark.read.parquet(settings.lake("clean", "trips")).where(
            (F.col("service") == SERVICE) & ((F.col("year") * 100 + F.col("month")).between(lo, hi))
        )
        stats.records_in = trips.count()
        out = baseline(window_counts(trips)).cache()
        try:
            stats.records_out = out.count()
            # 263 zones x 168 hours: one small file.
            out.coalesce(1).write.mode("overwrite").parquet(settings.lake("agg", "demand_baseline"))
        finally:
            out.unpersist()
    except Exception:
        write_run(spark, settings.lake("_runs"), stats.finish("failed"))
        raise
    write_run(spark, settings.lake("_runs"), stats.finish("success"))
    return stats


def main(argv: list[str] | None = None) -> RunStats:
    parser = argparse.ArgumentParser(description="Build the zone x hour-of-week demand baseline.")
    parser.add_argument("--start", required=True, help="first month, YYYY-MM")
    parser.add_argument("--end", required=True, help="last month, YYYY-MM")
    parser.add_argument(
        "--master", default=None, help="Spark master (default: SPARK_MASTER or local[*])"
    )
    args = parser.parse_args(argv)

    from cityflow.batch.spark import get_spark

    spark = get_spark(f"cityflow-anomaly-baseline-{args.start}-{args.end}", args.master)
    stats = build_baseline(spark, args.start, args.end, get_settings())
    print(json.dumps({"start": args.start, "end": args.end, **stats.as_row()}, default=str))
    return stats


if __name__ == "__main__":
    main()
