"""Zone demand forecast 1, 2 and 3 hours ahead: Spark MLlib GBT vs a last-week baseline.

Run (Dataproc): python -m cityflow.ml.forecast [--start 2024-01-01]
    [--eval-start 2025-04-01] [--eval-end 2025-07-01]

On the master, all SSH sessions of one user share a 3 GB memory limit (systemd user slice).
A client-mode driver next to an Airflow job can go over it; then the driver and the SSH
session die. Run the driver on YARN instead and read its output with ``yarn logs``:

    CITYFLOW_DATAPROC_WORKDIR=cityflow-3a CITYFLOW_SPARK_ARGS="--deploy-mode cluster \\
      --conf spark.yarn.submit.waitAppCompletion=false \\
      --conf spark.yarn.appMasterEnv.CITYFLOW_LAKE_URI=hdfs:///user/na4132_nyu_edu/cityflow \\
      --conf spark.dynamicAllocation.maxExecutors=8 --executor-memory 4g --executor-cores 2 \\
      --driver-memory 2g" make submit JOB=cityflow.ml.forecast ARGS="..."

Reads ``agg/zone_hour``, ``agg/weather_hourly`` and ``agg/subway_zone_hour``. Writes
``agg/features/`` (partitioned by year, month), ``agg/forecasts/``, ``agg/forecast_metrics/``
and one run row under ``_runs/``.

Split by target hour (hour_ts + h): train ``start <= target < eval_start``, test
``eval_start <= target < eval_end``. The first week of the range has no ``lag_1w``, so it
gives no training rows.

Model choices:
- GBT with maxIter 50, maxDepth 6, stepSize 0.1, subsamplingRate 0.8: small enough for the
  shared cluster (about 10 minutes per horizon on 8 executors), deep enough for
  zone x hour interactions.
- ``zone_id`` is one numeric feature, not one-hot. The lag features already carry each
  zone's level, and 263 one-hot columns would make every tree split search 263 times wider.
  Trees can still isolate zone ranges by thresholds when it helps.
- The feature vector also gets ``base_h<h>`` (pickups at the target hour last week). It is
  known at forecast time because h < 168.
- Missing weather or subway values become 0 (MLlib trees do not accept nulls).

Metrics: MAE over all test rows; MAPE as a fraction (0.25 = 25%) over test rows with
actual > 0, because a zero actual makes the percentage error undefined.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime, timedelta

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from cityflow.config import get_settings
from cityflow.ml.features import (
    FEATURE_COLUMNS,
    HORIZONS,
    build_features,
    dense_demand,
    holiday_frame,
)
from cityflow.runs import RunStats, write_run

JOB = "forecast"
GBT = "gbt"
BASELINE = "baseline_last_week"
PREDICTION_COLUMNS = ["zone_id", "target_hour", "horizon_h", "model", "predicted", "actual"]
FILL_ZERO = ["temp_c", "precip_mm", "snow_mm", "subway_lag_1h"]


def _metric_aggs(prediction_col: str = "predicted", actual_col: str = "actual") -> list[Column]:
    err = F.abs(F.col(prediction_col) - F.col(actual_col))
    return [
        F.avg(err).alias("mae"),
        F.avg(F.when(F.col(actual_col) > 0, err / F.col(actual_col))).alias("mape"),
        F.count(F.lit(1)).alias("n"),
    ]


def evaluate(df: DataFrame, prediction_col: str = "predicted", actual_col: str = "actual") -> dict:
    """Return ``{"mae", "mape", "n"}``. MAPE (a fraction) skips rows with actual <= 0."""
    row = df.agg(*_metric_aggs(prediction_col, actual_col)).first()
    return {"mae": row["mae"], "mape": row["mape"], "n": row["n"]}


def train_and_evaluate(
    spark: SparkSession,
    features: DataFrame,
    horizon: int,
    eval_start: str,
    eval_end: str,
    *,
    train_start: str | None = None,
    max_iter: int = 50,
    max_depth: int = 6,
    seed: int = 42,
) -> tuple[dict, DataFrame]:
    """Train a GBT for one horizon and score it and the last-week baseline on the test period.

    Returns ``(metrics, predictions)``. ``metrics`` maps ``gbt`` and ``baseline_last_week``
    to ``{"mae", "mape", "n"}``. ``predictions`` has ``PREDICTION_COLUMNS``.
    """
    label, base = f"y_h{horizon}", f"base_h{horizon}"
    inputs = [*FEATURE_COLUMNS, base]
    target = F.col("hour_ts") + F.expr(f"INTERVAL {int(horizon)} HOURS")
    rows = (
        features.withColumn("target_hour", target)
        .na.fill(0.0, FILL_ZERO)
        .dropna(subset=[c for c in inputs if c not in FILL_ZERO] + [label])
        .withColumn("label", F.col(label).cast("double"))
    )
    lo, hi = F.to_timestamp(F.lit(eval_start)), F.to_timestamp(F.lit(eval_end))
    train = rows.where(F.col("target_hour") < lo)
    if train_start:
        train = train.where(F.col("target_hour") >= F.to_timestamp(F.lit(train_start)))
    test = rows.where((F.col("target_hour") >= lo) & (F.col("target_hour") < hi))

    assembler = VectorAssembler(inputCols=inputs, outputCol="features")
    gbt = GBTRegressor(
        featuresCol="features",
        labelCol="label",
        maxIter=max_iter,
        maxDepth=max_depth,
        stepSize=0.1,
        subsamplingRate=0.8,
        maxBins=64,
        seed=seed,
    )
    model = gbt.fit(assembler.transform(train))
    scored = model.transform(assembler.transform(test))

    def _rows(df: DataFrame, name: str, predicted: Column) -> DataFrame:
        return df.select(
            "zone_id",
            "target_hour",
            F.lit(horizon).cast("int").alias("horizon_h"),
            F.lit(name).alias("model"),
            predicted.cast("double").alias("predicted"),
            F.col("label").alias("actual"),
        )

    predictions = _rows(
        scored,
        GBT,
        F.greatest(F.col("prediction"), F.lit(0.0)),  # demand is never negative
    ).unionByName(_rows(test, BASELINE, F.col(base)))
    metrics = {
        r["model"]: {"mae": r["mae"], "mape": r["mape"], "n": r["n"]}
        for r in predictions.groupBy("model").agg(*_metric_aggs()).collect()
    }
    return metrics, predictions


def month_bounds(start: str, end: str) -> tuple[int, int]:
    """Return (first, last) partition months as YYYYMM for hours in [start, end).

    An end on the first of a month excludes that month, so the job never reads a partition
    that the monthly pipeline may be rewriting at the same time.
    """
    lo = date.fromisoformat(start[:10])
    hi = datetime.fromisoformat(end) - timedelta(microseconds=1)
    return lo.year * 100 + lo.month, hi.year * 100 + hi.month


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description="GBT zone demand forecast vs last-week baseline.")
    parser.add_argument("--start", default="2024-01-01", help="first hour of history")
    parser.add_argument("--eval-start", default="2025-04-01", help="first target hour of test")
    parser.add_argument(
        "--eval-end", default="2025-07-01", help="end of test (exclusive) and of the feature range"
    )
    parser.add_argument("--train-start", default=None, help="first target hour of training")
    parser.add_argument("--horizons", default=",".join(map(str, HORIZONS)))
    parser.add_argument("--max-iter", type=int, default=50)
    parser.add_argument("--max-depth", type=int, default=6)
    parser.add_argument(
        "--master", default=None, help="Spark master (default: SPARK_MASTER or local[*])"
    )
    args = parser.parse_args(argv)
    horizons = [int(h) for h in args.horizons.split(",")]

    from cityflow.batch.spark import get_spark

    settings = get_settings()
    spark = get_spark(f"cityflow-forecast-{args.eval_start}", args.master)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    # Parquet TIMESTAMP_MICROS is UTC-adjusted, so pyarrow reads timestamps with tz=UTC.
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    stats = RunStats(job=JOB)
    try:
        lo_ym, hi_ym = month_bounds(args.start, args.eval_end)
        ym = F.col("year") * 100 + F.col("month")
        in_range = (ym >= lo_ym) & (ym <= hi_ym)
        zone_hour = spark.read.parquet(settings.lake("agg", "zone_hour")).where(in_range)
        # join_context rewrites all of agg/weather_hourly every month. Copy the small table
        # (one row per hour) to the driver now, so a concurrent rewrite cannot remove the
        # files under a running job.
        raw_weather = spark.read.parquet(settings.lake("agg", "weather_hourly"))
        weather = spark.createDataFrame(raw_weather.collect(), raw_weather.schema)
        subway = spark.read.parquet(settings.lake("agg", "subway_zone_hour")).where(in_range)
        years = list(range(int(args.start[:4]), int(args.eval_end[:4]) + 1))
        demand = dense_demand(spark, zone_hour, args.start, args.eval_end)
        features = build_features(demand, weather, subway, holiday_frame(spark, years))
        (
            features.withColumn("year", F.year("hour_ts"))
            .withColumn("month", F.month("hour_ts"))
            .repartition("year", "month")
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .parquet(settings.lake("agg", "features"))
        )
        features = spark.read.parquet(settings.lake("agg", "features")).where(in_range).cache()
        stats.records_in = features.count()

        all_predictions = None
        metric_rows = []
        for h in horizons:
            metrics, predictions = train_and_evaluate(
                spark,
                features,
                h,
                args.eval_start,
                args.eval_end,
                train_start=args.train_start,
                max_iter=args.max_iter,
                max_depth=args.max_depth,
            )
            for model, m in sorted(metrics.items()):
                metric_rows.append({"model": model, "horizon_h": h, **m})
                print(json.dumps({"horizon_h": h, "model": model, **m}), flush=True)
            all_predictions = (
                predictions if all_predictions is None else all_predictions.unionByName(predictions)
            )

        all_predictions.coalesce(8).write.mode("overwrite").parquet(
            settings.lake("agg", "forecasts")
        )
        stats.records_out = spark.read.parquet(settings.lake("agg", "forecasts")).count()
        (
            spark.createDataFrame(
                metric_rows, "model string, horizon_h int, mae double, mape double, n long"
            )
            .withColumn("eval_start", F.to_timestamp(F.lit(args.eval_start)))
            .withColumn("eval_end", F.to_timestamp(F.lit(args.eval_end)))
            .select("model", "horizon_h", "eval_start", "eval_end", "mae", "mape", "n")
            .coalesce(1)
            .write.mode("overwrite")
            .parquet(settings.lake("agg", "forecast_metrics"))
        )
        features.unpersist()
    except BaseException:
        stats.finish("failed")
        write_run(spark, settings.lake("_runs"), stats)
        raise
    stats.finish("success")
    write_run(spark, settings.lake("_runs"), stats)
    summary = {
        "run_id": stats.run_id,
        "start": args.start,
        "eval_start": args.eval_start,
        "eval_end": args.eval_end,
        "features": stats.records_in,
        "forecasts": stats.records_out,
        "metrics": metric_rows,
    }
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    main()
