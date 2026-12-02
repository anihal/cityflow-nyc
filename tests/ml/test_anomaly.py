from datetime import datetime

import pytest

from cityflow.ml.anomaly import (
    ANOMALY_COLUMNS,
    BASELINE_COLUMNS,
    baseline,
    build_baseline,
    score,
    window_counts,
)

COUNTS_SCHEMA = "zone_id int, window_start timestamp, pickups int, avg_duration_min double"
BASELINE_SCHEMA = (
    "zone_id int, hour_of_week int, mean_pickups double, std_pickups double, "
    "mean_duration double, std_duration double"
)


def _trip(service: str, pickup: datetime, minutes: float, pu_zone: int = 161) -> tuple:
    return (service, pickup, pu_zone, float(minutes), pickup.year, pickup.month)


TRIP_SCHEMA = (
    "service string, pickup_ts timestamp, pu_zone int, duration_min double, year int, month int"
)


@pytest.mark.spark
def test_window_counts_dense_and_yellow_only(spark):
    trips = spark.createDataFrame(
        [
            _trip("yellow", datetime(2024, 1, 1, 0, 1), 10),
            _trip("yellow", datetime(2024, 1, 1, 0, 14), 20),
            _trip("yellow", datetime(2024, 1, 1, 0, 16), 5, pu_zone=237),
            _trip("green", datetime(2024, 1, 1, 0, 2), 99),
        ],
        TRIP_SCHEMA,
    )
    out = window_counts(trips)
    assert out.columns == ["zone_id", "window_start", "pickups", "avg_duration_min"]
    rows = {(r["zone_id"], r["window_start"]): r for r in out.collect()}
    # Two windows with trips (00:00, 00:15) x 263 zones.
    assert len(rows) == 2 * 263
    first = rows[(161, datetime(2024, 1, 1, 0, 0))]
    assert (first["pickups"], first["avg_duration_min"]) == (2, 15.0)
    assert rows[(237, datetime(2024, 1, 1, 0, 15))]["pickups"] == 1
    empty = rows[(161, datetime(2024, 1, 1, 0, 15))]
    assert (empty["pickups"], empty["avg_duration_min"]) == (0, None)


@pytest.mark.spark
def test_baseline_mean_std(spark):
    # 2024-01-01 is a Monday: 00:00 and 00:15 fall in hour_of_week 0; the next Monday
    # (2024-01-08) adds two more windows. Tuesday 01:00 is hour_of_week 25.
    counts = spark.createDataFrame(
        [
            (161, datetime(2024, 1, 1, 0, 0), 2, 10.0),
            (161, datetime(2024, 1, 1, 0, 15), 4, 20.0),
            (161, datetime(2024, 1, 8, 0, 0), 6, None),
            (161, datetime(2024, 1, 8, 0, 30), 0, None),
            (161, datetime(2024, 1, 2, 1, 0), 5, 7.0),
        ],
        COUNTS_SCHEMA,
    )
    out = baseline(counts)
    assert out.columns == BASELINE_COLUMNS
    rows = {(r["zone_id"], r["hour_of_week"]): r for r in out.collect()}
    assert set(rows) == {(161, 0), (161, 25)}
    monday = rows[(161, 0)]
    assert monday["mean_pickups"] == pytest.approx(3.0)
    # Sample std of 2, 4, 6, 0.
    assert monday["std_pickups"] == pytest.approx(2.5819889, rel=1e-6)
    # Duration stats skip windows without trips.
    assert monday["mean_duration"] == pytest.approx(15.0)
    assert monday["std_duration"] == pytest.approx(7.0710678, rel=1e-6)
    tuesday = rows[(161, 25)]
    assert tuesday["mean_pickups"] == 5.0
    assert tuesday["std_pickups"] is None  # one window: no sample std


def _baseline(spark, rows):
    return spark.createDataFrame(rows, BASELINE_SCHEMA)


@pytest.mark.spark
def test_score_flags_spike(spark):
    base = _baseline(spark, [(161, 0, 10.0, 2.0, 12.0, 3.0), (237, 0, 10.0, 2.0, 12.0, 3.0)])
    windows = spark.createDataFrame(
        [
            (161, datetime(2024, 1, 1, 0, 0), 30, 12.0),  # pickups z = +10
            (237, datetime(2024, 1, 1, 0, 0), 15, 30.0),  # pickups z = 2.5, duration z = +6
            (161, datetime(2024, 1, 1, 0, 15), 4, 12.0),  # pickups z = -3: not beyond 3
        ],
        COUNTS_SCHEMA,
    )
    out = score(windows, base)
    assert out.columns == ANOMALY_COLUMNS
    got = {(r["zone_id"], r["metric"]): r for r in out.collect()}
    assert set(got) == {(161, "pickups"), (237, "avg_duration_min")}
    spike = got[(161, "pickups")]
    assert spike["window_start"] == datetime(2024, 1, 1, 0, 0)
    assert (spike["value"], spike["expected"], spike["z_score"]) == (30.0, 10.0, 10.0)
    assert got[(237, "avg_duration_min")]["z_score"] == pytest.approx(6.0)


@pytest.mark.spark
def test_score_ignores_zero_std(spark):
    base = _baseline(
        spark,
        [
            (161, 0, 10.0, 0.0, 12.0, None),  # zero / missing std: never divide
            (237, 0, 0.5, 0.1, None, None),  # expected below min_expected
        ],
    )
    windows = spark.createDataFrame(
        [
            (161, datetime(2024, 1, 1, 0, 0), 100, 50.0),
            (237, datetime(2024, 1, 1, 0, 0), 9, 10.0),
        ],
        COUNTS_SCHEMA,
    )
    assert score(windows, base).collect() == []
    # A lower min_expected lets zone 237 through.
    got = score(windows, base, min_expected=0.1).collect()
    assert [(r["zone_id"], r["metric"]) for r in got] == [(237, "pickups")]


@pytest.mark.spark
def test_build_baseline_reads_yellow_months(spark, hadoop_fs, tmp_path):
    from cityflow.config import Settings

    settings = Settings(
        data_dir=tmp_path, lake_uri=str(tmp_path), postgres_dsn="", kafka_bootstrap=""
    )
    trips = spark.createDataFrame(
        [
            _trip("yellow", datetime(2024, 1, 1, 0, 1), 10),
            _trip("yellow", datetime(2024, 2, 5, 0, 1), 10),
            _trip("yellow", datetime(2024, 3, 4, 0, 1), 10),  # outside --end
            _trip("green", datetime(2024, 1, 1, 0, 3), 10),
        ],
        TRIP_SCHEMA,
    )
    trips.write.partitionBy("service", "year", "month").parquet(settings.lake("clean", "trips"))
    stats = build_baseline(spark, "2024-01", "2024-02", settings)
    assert stats.status == "success"
    assert stats.records_in == 2
    out = spark.read.parquet(settings.lake("agg", "demand_baseline"))
    assert out.columns == BASELINE_COLUMNS
    assert stats.records_out == out.count() == 263  # one hour_of_week (Monday 00) x 263 zones
    row = out.where("zone_id = 161").collect()[0]
    assert (row["hour_of_week"], row["mean_pickups"]) == (0, 1.0)
    assert [p.name for p in (tmp_path / "_runs").iterdir()] == [stats.run_id]
    run = spark.read.json(settings.lake("_runs", stats.run_id)).collect()[0]
    assert (run["job"], run["records_out"]) == ("anomaly_baseline", 263)
