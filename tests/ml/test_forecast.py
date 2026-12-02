import json
import os
from datetime import datetime, timedelta

import pytest

from cityflow.ml.features import build_features, holiday_frame
from cityflow.ml.forecast import evaluate, main, month_bounds, train_and_evaluate

pytestmark = pytest.mark.spark

T0 = datetime(2024, 1, 1)  # a Monday
DAILY = [2, 1, 1, 1, 2, 5, 12, 25, 30, 22, 18, 20, 24, 22, 20, 21, 25, 32, 35, 28, 20, 14, 8, 4]


def _pickups(zone: int, i: int) -> int:
    """A learnable series: a daily shape per zone plus a level that flips every week."""
    week_level = 15 if (i // 168) % 2 else 0
    return zone * DAILY[i % 24] + week_level


def _features(spark, weeks: int = 6, zones=(1, 2, 3)):
    n = weeks * 168
    demand = spark.createDataFrame(
        [(z, T0 + timedelta(hours=i), _pickups(z, i)) for z in zones for i in range(n)],
        "zone_id int, hour_ts timestamp, pickups int",
    )
    weather = spark.createDataFrame(
        [(T0 + timedelta(hours=i), 3.0, 0.0, 0.0) for i in range(n)],
        "hour_ts timestamp, temp_c double, precip_mm double, snow_mm double",
    )
    subway = spark.createDataFrame([], "zone_id int, hour_ts timestamp, entries long")
    return build_features(demand, weather, subway, holiday_frame(spark, [2024]))


def test_month_bounds_excludes_end_month():
    assert month_bounds("2024-01-01", "2024-06-01") == (202401, 202405)
    assert month_bounds("2024-11-15", "2025-02-10 05:00:00") == (202411, 202502)


def test_mape_skips_zero_actuals(spark):
    df = spark.createDataFrame(
        [(10.0, 8.0), (4.0, 5.0), (0.0, 3.0)], "actual double, predicted double"
    )
    m = evaluate(df)
    # MAE over all rows: (2 + 1 + 3) / 3; MAPE only where actual > 0: (0.2 + 0.25) / 2.
    assert m["mae"] == pytest.approx(2.0)
    assert m["mape"] == pytest.approx(0.225)
    assert m["n"] == 3


def test_train_and_evaluate_small(spark):
    features = _features(spark).cache()

    metrics, predictions = train_and_evaluate(
        spark, features, 1, "2024-02-05", "2024-02-12", max_iter=20, max_depth=4
    )

    assert set(metrics) == {"gbt", "baseline_last_week"}
    # The week level flips, so last week's value is off by 15 on every row.
    assert metrics["baseline_last_week"]["mae"] == pytest.approx(15.0)
    assert metrics["gbt"]["mae"] < metrics["baseline_last_week"]["mae"] / 2
    assert predictions.columns == [
        "zone_id",
        "target_hour",
        "horizon_h",
        "model",
        "predicted",
        "actual",
    ]
    rows = predictions.collect()
    assert {r.model for r in rows} == {"gbt", "baseline_last_week"}
    assert {r.horizon_h for r in rows} == {1}
    hours = {r.target_hour for r in rows}
    assert min(hours) == datetime(2024, 2, 5) and max(hours) == datetime(2024, 2, 11, 23)
    assert len(rows) == 2 * 3 * 168
    base = next(
        r
        for r in rows
        if r.model == "baseline_last_week"
        and r.zone_id == 2
        and r.target_hour == datetime(2024, 2, 5, 8)
    )
    i = (datetime(2024, 2, 5, 8) - T0) // timedelta(hours=1)
    assert (base.predicted, base.actual) == (_pickups(2, i - 168), _pickups(2, i))
    features.unpersist()


def test_main_writes_outputs(spark, hadoop_fs, tmp_path):
    n = 5 * 168
    rows = [
        (z, T0 + timedelta(hours=i), "yellow", _pickups(z, i), 2024, 1 + (i >= 31 * 24))
        for z in (1, 2)
        for i in range(n)
    ]
    spark.createDataFrame(
        rows, "zone_id int, hour_ts timestamp, service string, pickups int, year int, month int"
    ).write.partitionBy("service", "year", "month").parquet(str(tmp_path / "agg" / "zone_hour"))
    spark.createDataFrame(
        [(T0 + timedelta(hours=i), 3.0, 0.0, 0.0) for i in range(n)],
        "hour_ts timestamp, temp_c double, precip_mm double, snow_mm double",
    ).write.parquet(str(tmp_path / "agg" / "weather_hourly"))
    spark.createDataFrame(
        [(1, T0, 5, 2024, 1)], "zone_id int, hour_ts timestamp, entries long, year int, month int"
    ).write.partitionBy("year", "month").parquet(str(tmp_path / "agg" / "subway_zone_hour"))
    os.environ["CITYFLOW_LAKE_URI"] = str(tmp_path)
    try:
        summary = main(
            [
                "--start",
                "2024-01-01",
                "--eval-start",
                "2024-01-29",
                "--eval-end",
                "2024-02-05",
                "--max-iter",
                "5",
            ]
        )
    finally:
        del os.environ["CITYFLOW_LAKE_URI"]

    assert {(m["model"], m["horizon_h"]) for m in summary["metrics"]} == {
        (model, h) for model in ("gbt", "baseline_last_week") for h in (1, 2, 3)
    }
    metrics = spark.read.parquet(str(tmp_path / "agg" / "forecast_metrics"))
    assert metrics.count() == 6
    assert set(metrics.columns) >= {"model", "horizon_h", "eval_start", "mae", "mape"}
    forecasts = spark.read.parquet(str(tmp_path / "agg" / "forecasts"))
    # 263 zones x 168 eval hours x 3 horizons x 2 models.
    assert forecasts.count() == 263 * 168 * 3 * 2
    features = spark.read.parquet(str(tmp_path / "agg" / "features"))
    assert {r.month for r in features.select("month").distinct().collect()} == {1, 2}
    run_dirs = list((tmp_path / "_runs").iterdir())
    run = json.loads(next(run_dirs[0].glob("part-*.json")).read_text())
    assert run["job"] == "forecast" and run["status"] == "success"
