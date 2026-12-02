"""Synthetic panels with planted effects for the analysis tests."""

from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from cityflow.analysis.panel import SERVICES, week_start


def synthetic_did_panel(
    effect: float = 0.2,
    start: date = date(2024, 6, 3),
    end: date = date(2025, 3, 2),
    post_start: date = date(2025, 1, 5),
    n_zones: int = 40,
    n_cbd: int = 10,
    noise: float = 0.05,
    seed: int = 7,
) -> pd.DataFrame:
    """Zone-day panel in the `zone_day_panel` layout.

    log(trips + 1) = zone level + week shock + `effect` * in_cbd * post + noise, for every
    service. Subway entries carry the same planted effect. CBD zones have a different level
    but the same trend as other zones (parallel trends hold).
    """
    rng = np.random.default_rng(seed)
    dates = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    weeks = sorted({week_start(d) for d in dates})
    week_shock = dict(zip(weeks, rng.normal(0, 0.1, len(weeks)), strict=True))
    rows = []
    for zone in range(1, n_zones + 1):
        in_cbd = zone <= n_cbd
        level = rng.normal(6.0 if in_cbd else 4.5, 0.3)
        for d in dates:
            post = d >= post_start
            mu = level + week_shock[week_start(d)] + effect * (in_cbd and post)
            subway = round(float(np.exp(mu + 1.0 + rng.normal(0, noise))))
            for service in SERVICES:
                y = mu + rng.normal(0, noise)
                rows.append(
                    {
                        "zone_id": zone,
                        "date": d,
                        "service": service,
                        "trips": round(float(np.exp(y))) - 1,
                        "avg_duration_min": 15.0
                        + 3.0 * in_cbd
                        + 2.0 * (in_cbd and post)
                        + rng.normal(0, 0.5),
                        "avg_fare": 20.0 + rng.normal(0, 0.5),
                        "cbd_fee_total": 0.0,
                        "subway_entries": subway,
                        "in_cbd": in_cbd,
                        "post": post,
                        "week": week_start(d),
                    }
                )
    return pd.DataFrame(rows)


@pytest.fixture(scope="session")
def did_panel() -> pd.DataFrame:
    return synthetic_did_panel()


def synthetic_zone_hours(
    rain_effect: float = -0.15,
    snow_effect: float = -0.3,
    holiday_effect: float = 0.1,
    n_zones: int = 25,
    n_days: int = 56,
    seed: int = 11,
) -> pd.DataFrame:
    """Zone-hour frame in the `build_zone_hours` layout with planted log effects."""
    rng = np.random.default_rng(seed)
    hours = pd.date_range("2024-03-04", periods=n_days * 24, freq="h")  # starts on a Monday
    n_h = len(hours)
    snow = rng.random(n_h) < 0.05
    rain = (rng.random(n_h) < 0.12) & ~snow
    holiday = np.isin(hours.normalize(), pd.to_datetime(["2024-03-18", "2024-04-08"]))
    how = hours.day_of_week * 24 + hours.hour
    week = hours.normalize() - pd.to_timedelta(hours.day_of_week, unit="D")
    week_codes = pd.factorize(week)[0]
    week_shock = rng.normal(0, 0.1, week_codes.max() + 1)[week_codes]
    frames = []
    for zone in range(1, n_zones + 1):
        level = rng.normal(4.0, 0.5)
        how_profile = rng.normal(0, 0.4, 168)[how]
        mu = (
            level
            + how_profile
            + week_shock
            + rain_effect * rain
            + snow_effect * snow
            + holiday_effect * holiday
        )
        y = mu + rng.normal(0, 0.05, n_h)
        frames.append(
            pd.DataFrame(
                {
                    "zone_id": zone,
                    "hour_ts": hours,
                    "pickups": np.round(np.exp(y)).astype(int) - 1,
                    "avg_duration_min": 14.0 + 2.5 * rain + 4.0 * snow + rng.normal(0, 0.3, n_h),
                    "rain": rain,
                    "snow": snow,
                    "holiday": holiday,
                }
            )
        )
    return pd.concat(frames, ignore_index=True)


@pytest.fixture(scope="session")
def make_did_panel():
    return synthetic_did_panel


@pytest.fixture(scope="session")
def make_zone_hours():
    return synthetic_zone_hours
