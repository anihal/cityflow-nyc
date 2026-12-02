from datetime import date, datetime, timedelta

import pytest

from cityflow.ml.features import (
    FEATURE_COLUMNS,
    build_features,
    dense_demand,
    holiday_frame,
)

pytestmark = pytest.mark.spark

T0 = datetime(2024, 1, 1)  # a Monday


def _zone_hour(spark, rows):
    return spark.createDataFrame(
        rows, "zone_id int, hour_ts timestamp, service string, pickups int"
    )


def _weather(spark, hours):
    return spark.createDataFrame(
        [(T0 + timedelta(hours=h), 5.0, 0.0, 0.0) for h in range(hours)],
        "hour_ts timestamp, temp_c double, precip_mm double, snow_mm double",
    )


def _subway(spark, rows):
    return spark.createDataFrame(rows, "zone_id int, hour_ts timestamp, entries long")


def test_dense_demand_fills_zero(spark):
    zh = _zone_hour(
        spark,
        [
            (1, T0, "yellow", 3),
            (1, T0, "fhvhv", 4),  # services add up
            (2, T0 + timedelta(hours=1), "green", 2),
            (1, T0 + timedelta(hours=5), "yellow", 9),  # outside [start, end)
        ],
    )

    out = dense_demand(spark, zh, "2024-01-01 00:00:00", "2024-01-01 02:00:00")

    assert out.columns == ["zone_id", "hour_ts", "pickups"]
    assert out.count() == 263 * 2
    got = {(r.zone_id, r.hour_ts): r.pickups for r in out.collect()}
    assert got[(1, T0)] == 7
    assert got[(2, T0 + timedelta(hours=1))] == 2
    assert got[(2, T0)] == 0
    assert got[(263, T0 + timedelta(hours=1))] == 0


def test_lags_and_labels(spark):
    n = 200
    demand = spark.createDataFrame(
        [(7, T0 + timedelta(hours=i), i) for i in range(n)],
        "zone_id int, hour_ts timestamp, pickups int",
    )
    subway = _subway(spark, [(7, T0 + timedelta(hours=i), 1000 + i) for i in range(n)])
    holidays = holiday_frame(spark, [2024])

    out = build_features(demand, _weather(spark, n), subway, holidays)

    assert set(FEATURE_COLUMNS) <= set(out.columns)
    rows = {r.hour_ts: r for r in out.collect()}
    r = rows[T0 + timedelta(hours=170)]
    assert (r.pickups, r.lag_1h, r.lag_2h, r.lag_3h, r.lag_1w) == (170, 169, 168, 167, 2)
    assert (r.y_h1, r.y_h2, r.y_h3) == (171, 172, 173)
    assert r.subway_lag_1h == 1169
    assert r.temp_c == 5.0
    # 2024-01-08 02:00 is a Monday: dow 0, hour_of_week 2.
    assert (r.hour, r.dow, r.hour_of_week) == (2, 0, 2)
    # 2024-01-01 is New Year's Day; 2024-01-08 is not a holiday.
    assert rows[T0].is_holiday == 1 and r.is_holiday == 0
    # No history before the first hour, no future after the last.
    assert rows[T0].lag_1h is None and rows[T0].lag_1w is None
    assert rows[T0 + timedelta(hours=n - 1)].y_h1 is None
    assert rows[T0 + timedelta(hours=n - 2)].y_h3 is None
    sunday = rows[T0 + timedelta(days=6, hours=23)]
    assert (sunday.dow, sunday.hour_of_week) == (6, 167)


def test_last_week_baseline(spark):
    n = 200
    demand = spark.createDataFrame(
        [(7, T0 + timedelta(hours=i), i) for i in range(n)],
        "zone_id int, hour_ts timestamp, pickups int",
    )
    out = build_features(
        demand, _weather(spark, n), _subway(spark, []), holiday_frame(spark, [2024])
    )
    rows = {r.hour_ts: r for r in out.collect()}
    r = rows[T0 + timedelta(hours=170)]
    # base_h = pickups at t + h - 168 hours: the target hour one week earlier.
    assert (r.base_h1, r.base_h2, r.base_h3) == (3, 4, 5)
    assert rows[T0 + timedelta(hours=165)].base_h3 == 0
    assert rows[T0 + timedelta(hours=164)].base_h3 is None
    assert r.subway_lag_1h == 0  # no subway rows means 0 entries


def test_holiday_frame(spark):
    rows = holiday_frame(spark, [2025]).collect()
    assert date(2025, 11, 27) in {r.date for r in rows}
