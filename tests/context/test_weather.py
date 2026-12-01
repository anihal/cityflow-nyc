from datetime import datetime

import pytest

from cityflow.context.weather import WEATHER_COLUMNS, weather_hourly

pytestmark = pytest.mark.spark

SCHEMA = "ts string, temp_c double, precip_mm double, snow_mm double"


def test_weather_hourly_dedupes(spark):
    raw = spark.createDataFrame(
        [
            ("2024-11-03 01:00:00", 10.0, 1.0, 0.0),  # DST fall-back repeats 01:00
            ("2024-11-03 01:00:00", 12.0, 0.5, 0.2),
            ("2024-11-03 02:00:00", 9.0, 0.0, 0.0),
        ],
        SCHEMA,
    )
    out = weather_hourly(spark, raw)
    assert out.columns == WEATHER_COLUMNS
    assert [r.asDict() for r in out.orderBy("hour_ts").collect()] == [
        {"hour_ts": datetime(2024, 11, 3, 1), "temp_c": 11.0, "precip_mm": 1.5, "snow_mm": 0.2},
        {"hour_ts": datetime(2024, 11, 3, 2), "temp_c": 9.0, "precip_mm": 0.0, "snow_mm": 0.0},
    ]


def test_weather_hourly_truncates_to_hour(spark):
    raw = spark.createDataFrame([("2024-01-01 00:51:00", 5.0, None, None)], SCHEMA)
    row = weather_hourly(spark, raw).collect()[0]
    assert row.hour_ts == datetime(2024, 1, 1, 0)
    assert row.precip_mm is None
