import numpy as np
import pandas as pd
import pytest

from cityflow.analysis.weather_effects import build_zone_hours, fit


def test_weather_effects_recovers_rain_effect(make_zone_hours):
    out = fit(make_zone_hours()).set_index(["factor", "metric"])
    assert out.loc[("rain", "log_pickups"), "estimate"] == pytest.approx(-0.15, abs=0.02)
    assert out.loc[("snow", "log_pickups"), "estimate"] == pytest.approx(-0.3, abs=0.03)
    assert out.loc[("holiday", "log_pickups"), "estimate"] == pytest.approx(0.1, abs=0.03)
    assert out.loc[("rain", "avg_duration_min"), "estimate"] == pytest.approx(2.5, abs=0.1)
    assert out.loc[("snow", "avg_duration_min"), "estimate"] == pytest.approx(4.0, abs=0.15)
    assert (out.std_error > 0).all()
    assert out.loc[("rain", "log_pickups"), "n"] == 25 * 56 * 24


def test_weather_effects_columns(make_zone_hours):
    out = fit(make_zone_hours())
    assert list(out.columns) == ["factor", "metric", "estimate", "std_error", "n"]
    assert len(out) == 6


def test_weather_effects_drops_sparse_zones(make_zone_hours):
    zh = make_zone_hours()
    zh.loc[zh.zone_id == 1, "pickups"] = 0
    out = fit(zh).set_index(["factor", "metric"])
    assert out.loc[("rain", "log_pickups"), "n"] == 24 * 56 * 24


def test_build_zone_hours_flags():
    hours = pd.to_datetime(["2024-07-04 10:00", "2024-07-04 11:00", "2024-07-05 10:00"])
    demand = pd.DataFrame(
        {
            "zone_id": [1, 1],
            "hour_ts": hours[:2],
            "pickups": [5, 7],
            "avg_duration_min": [10.0, 12.0],
        }
    )
    weather = pd.DataFrame(
        {
            "hour_ts": hours,
            "precip_mm": [0.6, 1.0, 0.2],
            "snow_mm": [0.0, 0.5, 0.0],
        }
    )
    zones = [1, 2]
    zh = build_zone_hours(demand, weather, zones, hours=hours)
    assert len(zh) == 6  # dense: 2 zones x 3 hours
    zh = zh.set_index(["zone_id", "hour_ts"])
    first, second, third = hours
    assert zh.loc[(1, first), "rain"] and not zh.loc[(1, first), "snow"]
    assert zh.loc[(1, second), "snow"] and not zh.loc[(1, second), "rain"]  # snow wins
    assert not zh.loc[(1, third), "rain"]  # 0.2 mm is below the rain threshold
    assert zh.loc[(1, first), "holiday"]  # Independence Day
    assert not zh.loc[(1, third), "holiday"]
    assert zh.loc[(2, first), "pickups"] == 0
    assert np.isnan(zh.loc[(2, first), "avg_duration_min"])


def test_build_zone_hours_drops_hours_without_weather():
    hours = pd.to_datetime(["2024-07-04 10:00", "2024-07-04 11:00"])
    demand = pd.DataFrame(
        {"zone_id": [1], "hour_ts": hours[:1], "pickups": [5], "avg_duration_min": [10.0]}
    )
    weather = pd.DataFrame({"hour_ts": hours[:1], "precip_mm": [0.0], "snow_mm": [0.0]})
    zh = build_zone_hours(demand, weather, [1], hours=hours)
    assert len(zh) == 1
