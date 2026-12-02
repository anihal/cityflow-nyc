import math

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import pytest

from cityflow.dashboard import analytics as an

Z = 1.959963984540054


# ---------- frames shaped like the Postgres tables ----------


def did_rows() -> pd.DataFrame:
    """``congestion_did`` rows: (metric, estimate, std_error, pre_in, pre_out, post_in, post_out)."""
    rows = [
        ("log_trips_fhvhv", -0.10, 0.02, 6.1, 5.0, 6.0, 5.0),
        ("log_trips_fhvhv_placebo", 0.01, 0.02, 6.1, 5.0, 6.1, 5.0),
        ("log_trips_all", -0.08, 0.05, 6.5, 5.2, 6.4, 5.2),
        ("log_trips_all_placebo", 0.20, 0.05, 6.5, 5.2, 6.7, 5.2),
        ("avg_fare_all", 1.50, 0.50, 30.0, 25.0, 32.0, 25.5),
        ("avg_duration_min_yellow", -0.40, 0.30, 18.0, 16.0, 17.5, 16.0),
        ("log_subway_entries", 0.03, 0.01, 8.0, 6.0, 8.1, 6.0),
        ("log_subway_entries_placebo", 0.00, 0.01, 8.0, 6.0, 8.0, 6.0),
    ]
    return pd.DataFrame(
        rows,
        columns=["metric", "estimate", "std_error", "pre_in", "pre_out", "post_in", "post_out"],
    )


def weather_rows() -> pd.DataFrame:
    """``weather_effects`` rows: (factor, metric, estimate, std_error, n)."""
    return pd.DataFrame(
        [
            ("rain", "log_pickups", 0.093087, 0.011741, 921932),
            ("snow", "log_pickups", -0.019864, 0.041263, 921932),
            ("holiday", "log_pickups", 0.040432, 0.057830, 921932),
            ("rain", "avg_duration_min", -0.119342, 0.090658, 910087),
        ],
        columns=["factor", "metric", "estimate", "std_error", "n"],
    )


def weekly_rows() -> pd.DataFrame:
    """Output of ``CBD_WEEKLY_SQL``: (week_start, in_cbd, pickups, hours)."""
    weeks = pd.date_range("2024-12-02", periods=8, freq="7D")  # Mondays; toll week is 2024-12-30
    rows = []
    for i, w in enumerate(weeks):
        post = w >= pd.Timestamp("2025-01-05")
        rows.append((w, True, 1000 if not post else 900, 168))
        rows.append((w, False, 5000, 168))  # flat outside the CBD
    rows.append((pd.Timestamp("2025-01-27"), True, 50, 10))  # partial last week
    rows.append((pd.Timestamp("2025-01-27"), False, 300, 10))
    return pd.DataFrame(rows, columns=["week_start", "in_cbd", "pickups", "hours"])


def metric_rows() -> pd.DataFrame:
    """``forecast_metrics`` rows (model, horizon_h, eval_start, mae, mape)."""
    old = pd.Timestamp("2025-01-01", tz="UTC")
    new = pd.Timestamp("2025-04-01", tz="UTC")
    rows = []
    for h, (g, b) in {1: (2.0, 4.0), 2: (2.5, 4.0), 3: (3.0, 4.0)}.items():
        rows.append(("gbt", h, new, g, g / 10))
        rows.append(("baseline_last_week", h, new, b, b / 10))
    rows.append(("gbt", 1, old, 99.0, 9.9))  # stale run, must be ignored
    return pd.DataFrame(rows, columns=["model", "horizon_h", "eval_start", "mae", "mape"])


def forecast_rows() -> pd.DataFrame:
    """``forecasts`` rows for one zone and horizon."""
    hours = pd.date_range("2025-04-07", periods=4, freq="h", tz="UTC")
    rows = []
    for t in hours:
        rows.append((161, t, 1, "gbt", 10.0, 11.0))
        rows.append((161, t, 1, "baseline_last_week", 8.0, 11.0))
    return pd.DataFrame(
        rows, columns=["zone_id", "target_hour", "horizon_h", "model", "predicted", "actual"]
    )


def anomaly_rows() -> pd.DataFrame:
    """``anomalies`` joined to ``zones`` (zone, borough)."""
    return pd.DataFrame(
        {
            "zone_id": [113, 231],
            "zone": ["Greenwich Village North", "TriBeCa/Civic Center"],
            "borough": ["Manhattan", "Manhattan"],
            "window_start": pd.to_datetime(
                ["2024-01-02 21:30:00+00:00", "2024-01-02 21:15:00+00:00"]
            ),
            "metric": ["pickups", "avg_duration_min"],
            "value": [20.0, 7.0],
            "expected": [5.0, 14.0],
            "z_score": [4.5, -3.7],
        }
    )


# ---------- effect math ----------


def test_pct_ci_is_exp_transform_of_log_ci():
    lo, mid, hi = an.pct_ci(-0.10, 0.02)
    assert mid == pytest.approx(math.exp(-0.10) - 1)
    assert lo == pytest.approx(math.exp(-0.10 - Z * 0.02) - 1)
    assert hi == pytest.approx(math.exp(-0.10 + Z * 0.02) - 1)
    assert lo < mid < hi


def test_did_table_effects_and_units():
    t = an.did_table(did_rows())
    fhv = t.set_index("metric").loc["log_trips_fhvhv"]
    assert fhv["unit"] == "%"
    assert fhv["effect"] == pytest.approx(100 * (math.exp(-0.10) - 1))
    assert fhv["effect_low"] == pytest.approx(100 * (math.exp(-0.10 - Z * 0.02) - 1))
    assert fhv["effect_high"] == pytest.approx(100 * (math.exp(-0.10 + Z * 0.02) - 1))
    assert bool(fhv["significant"]) is True
    assert fhv["outcome"] == "Trips (pickups)"
    assert fhv["service"] == "Uber/Lyft (FHVHV)"

    fare = t.set_index("metric").loc["avg_fare_all"]
    assert fare["unit"] == "$"
    assert fare["effect"] == pytest.approx(1.50)
    assert fare["effect_low"] == pytest.approx(1.50 - Z * 0.50)
    assert fare["service"] == "All services"

    sub = t.set_index("metric").loc["log_subway_entries"]
    assert sub["service"] == "Subway"


def test_did_table_splits_placebo_and_checks_pretrend():
    t = an.did_table(did_rows())
    assert set(t["metric"]) == {
        "log_trips_fhvhv",
        "log_trips_all",
        "avg_fare_all",
        "avg_duration_min_yellow",
        "log_subway_entries",
    }
    by = t.set_index("metric")
    assert by.loc["log_trips_fhvhv", "pretrend"] == "passes"  # placebo CI covers 0
    assert by.loc["log_trips_all", "pretrend"] == "fails"  # placebo 0.20 +- 0.10
    assert by.loc["avg_fare_all", "pretrend"] == "not run"
    assert by.loc["log_trips_fhvhv", "placebo_effect_text"].endswith("%)")
    assert by.loc["avg_fare_all", "placebo_effect_text"] == ""


def test_did_table_without_placebo_rows():
    df = did_rows()
    t = an.did_table(df[~df["metric"].str.endswith("_placebo")])
    assert (t["pretrend"] == "not run").all()


def test_did_table_empty():
    empty = did_rows().iloc[0:0]
    t = an.did_table(empty)
    assert t.empty
    assert {"metric", "effect", "effect_low", "effect_high"} <= set(t.columns)


def test_effect_text_formats():
    assert an.effect_text(-9.52, -13.0, -5.9, "%") == "-9.5% (-13.0% to -5.9%)"
    assert an.effect_text(1.5, 0.52, 2.48, "$") == "+$1.50 (+$0.52 to +$2.48)"
    assert an.effect_text(-0.4, -0.99, 0.19, "min") == "-0.40 min (-0.99 to +0.19)"


def test_weather_table():
    t = an.weather_table(weather_rows())
    rain = t[(t["factor"] == "rain") & (t["metric"] == "log_pickups")].iloc[0]
    assert rain["unit"] == "%"
    assert rain["effect"] == pytest.approx(100 * (math.exp(0.093087) - 1))
    assert rain["effect_low"] == pytest.approx(100 * (math.exp(0.093087 - Z * 0.011741) - 1))
    assert bool(rain["significant"]) is True
    assert rain["factor_label"] == "Rain hour"
    assert rain["outcome"] == "Pickups"
    snow = t[(t["factor"] == "snow")].iloc[0]
    assert bool(snow["significant"]) is False
    dur = t[t["metric"] == "avg_duration_min"].iloc[0]
    assert dur["unit"] == "min"
    assert dur["effect"] == pytest.approx(-0.119342)
    assert dur["effect_high"] == pytest.approx(-0.119342 + Z * 0.090658)


def test_weather_table_empty():
    t = an.weather_table(weather_rows().iloc[0:0])
    assert t.empty


def test_effects_figure_has_error_bars():
    fig = an.effects_figure(an.weather_table(weather_rows()), label_col="factor_label")
    assert isinstance(fig, go.Figure)
    assert len(fig.data) >= 1
    assert fig.data[0].error_x is not None


# ---------- CBD weekly trend ----------


def test_cbd_weekly_sql_uses_params():
    sql, params = an.cbd_weekly_sql("2024-01-01", "2025-07-01", ("yellow", "fhvhv"))
    assert "2024-01-01" not in sql and "yellow" not in sql
    assert params == (["yellow", "fhvhv"], "2024-01-01", "2025-07-01")
    assert sql.count("%s") == 3


def test_weekly_cbd_trend_drops_partial_weeks_and_indexes():
    trend = an.weekly_cbd_trend(weekly_rows())
    assert pd.Timestamp("2025-01-27") not in set(trend["week_start"])
    cbd = trend[trend["in_cbd"]]
    pre = cbd[cbd["period"] == "pre"]
    assert pre["index"].mean() == pytest.approx(100)
    assert set(trend["period"]) == {"pre", "toll week", "post"}
    toll_week = trend[trend["period"] == "toll week"]["week_start"].unique()
    assert list(toll_week) == [pd.Timestamp("2024-12-30")]
    assert set(trend["group"]) == {"CBD (toll zone)", "Rest of NYC"}


def test_weekly_cbd_trend_reads_stored_wall_clock():
    raw = weekly_rows()
    raw["week_start"] = raw["week_start"].dt.tz_localize("UTC")
    trend = an.weekly_cbd_trend(raw)
    assert trend["week_start"].dt.tz is None
    assert trend["week_start"].min() == pd.Timestamp("2024-12-02")


def test_naive_did():
    out = an.naive_did(an.weekly_cbd_trend(weekly_rows()))
    assert out["cbd_change_pct"] == pytest.approx(-10.0)
    assert out["rest_change_pct"] == pytest.approx(0.0)
    assert out["gap_pct"] == pytest.approx(-10.0)
    assert out["pre_weeks"] == 4 and out["post_weeks"] == 3
    assert out["basis"] == "all pre-toll weeks"


def test_naive_did_matches_same_weeks_a_year_earlier():
    # 2024 weeks: CBD 800 in January (season low), 1200 later; 2025 January post weeks: 760.
    rows = []
    for w in pd.date_range("2024-01-01", "2025-01-27", freq="7D"):
        if w >= pd.Timestamp("2025-01-06"):
            cbd, rest = 760, 5000
        elif w < pd.Timestamp("2024-02-01"):
            cbd, rest = 800, 4000
        else:
            cbd, rest = 1200, 6000
        rows += [(w, True, cbd, 168), (w, False, rest, 168)]
    raw = pd.DataFrame(rows, columns=["week_start", "in_cbd", "pickups", "hours"])
    out = an.naive_did(an.weekly_cbd_trend(raw))
    assert out["basis"] == "same weeks a year earlier"
    assert out["post_weeks"] == 4  # 2025-01-06 .. 2025-01-27
    assert out["cbd_change_pct"] == pytest.approx(-5.0)  # 760 vs 800
    assert out["rest_change_pct"] == pytest.approx(25.0)  # 5000 vs 4000
    assert out["gap_pct"] == pytest.approx(100 * (0.95 / 1.25 - 1))


def test_naive_did_without_post_period():
    df = weekly_rows()
    df = df[df["week_start"] < pd.Timestamp("2024-12-30")]
    assert an.naive_did(an.weekly_cbd_trend(df)) is None


def test_cbd_trend_figure_marks_toll_start():
    fig = an.cbd_trend_figure(an.weekly_cbd_trend(weekly_rows()))
    assert len(fig.data) == 2
    xs = [s.x0 for s in fig.layout.shapes]
    assert pd.Timestamp("2025-01-05") in [pd.Timestamp(x) for x in xs]


def test_weekly_cbd_trend_empty():
    t = an.weekly_cbd_trend(weekly_rows().iloc[0:0])
    assert t.empty
    assert an.naive_did(t) is None


# ---------- forecast ----------


def test_forecast_metric_table_pivot_and_improvement():
    t = an.forecast_metric_table(metric_rows())
    assert list(t["horizon_h"]) == [1, 2, 3]
    h1 = t.set_index("horizon_h").loc[1]
    assert h1["mae_gbt"] == pytest.approx(2.0)  # latest eval_start only
    assert h1["mae_baseline"] == pytest.approx(4.0)
    assert h1["mae_improvement_pct"] == pytest.approx(50.0)
    assert h1["mape_improvement_pct"] == pytest.approx(50.0)
    assert t.set_index("horizon_h").loc[3, "mae_improvement_pct"] == pytest.approx(25.0)


def test_forecast_metric_table_missing_baseline():
    df = metric_rows()
    t = an.forecast_metric_table(df[df["model"] == "gbt"])
    assert t["mae_improvement_pct"].isna().all()


def test_forecast_metric_table_empty():
    t = an.forecast_metric_table(metric_rows().iloc[0:0])
    assert t.empty
    assert "mae_improvement_pct" in t.columns


def test_forecast_series_sql_uses_params():
    sql, params = an.forecast_series_sql(161, 2, pd.Timestamp("2025-04-07"))
    assert "161" not in sql
    assert params == (161, 2, pd.Timestamp("2025-04-07"), pd.Timestamp("2025-04-14"))


def test_forecast_series_figure():
    fig = an.forecast_series_figure(forecast_rows())
    names = {t.name for t in fig.data}
    assert names == {"Actual", "GBT model", "Same hour last week"}
    actual = next(t for t in fig.data if t.name == "Actual")
    assert pd.Timestamp(actual.x[0]).tzinfo is None
    assert list(actual.y) == [11.0] * 4


def test_week_starts():
    weeks = an.week_starts(pd.Timestamp("2025-04-01 05:00"), pd.Timestamp("2025-04-20"))
    assert weeks[0] == pd.Timestamp("2025-03-31")
    assert weeks[-1] == pd.Timestamp("2025-04-14")
    assert len(weeks) == 3


# ---------- live stream ----------


def test_anomaly_table():
    t = an.anomaly_table(anomaly_rows())
    assert list(t["direction"]) == ["spike", "drop"]
    assert list(t["metric_label"]) == ["Pickups", "Avg trip minutes"]
    assert t["window_start"].dt.tz is None
    assert t["window_start"].iloc[0] == pd.Timestamp("2024-01-02 21:30")
    assert t["vs_expected_pct"].iloc[0] == pytest.approx(300.0)


def test_anomaly_table_zero_expected():
    df = anomaly_rows()
    df.loc[0, "expected"] = 0.0
    t = an.anomaly_table(df)
    assert np.isnan(t["vs_expected_pct"].iloc[0])


def test_anomaly_table_empty():
    assert an.anomaly_table(anomaly_rows().iloc[0:0]).empty


def test_stream_sql_builders_use_params():
    for (sql, params), want in (
        (an.stream_series_sql(24), (24,)),
        (an.busiest_zones_sql(24, 15), (24, 15)),
        (an.recent_anomalies_sql(24, 100), (24, 100)),
        (an.zone_stream_sql(161, 12), (12, 161)),
    ):
        assert params == want
        assert sql.count("%s") == len(want)


def test_stream_series_figure():
    series = pd.DataFrame(
        {
            "window_start": pd.date_range("2024-01-01", periods=4, freq="15min", tz="UTC"),
            "pickups": [10, 12, 9, 30],
            "zones": [5, 5, 5, 6],
        }
    )
    fig = an.stream_series_figure(series, an.anomaly_table(anomaly_rows()))
    assert len(fig.data) >= 1
    assert pd.Timestamp(fig.data[0].x[0]).tzinfo is None


def test_zone_stream_figure_band():
    df = pd.DataFrame(
        {
            "window_start": pd.date_range("2024-01-01", periods=3, freq="15min", tz="UTC"),
            "pickups": [3, 4, 20],
            "mean_pickups": [3.0, 3.0, 3.0],
            "std_pickups": [1.0, 1.0, 1.0],
        }
    )
    fig = an.zone_stream_figure(df)
    upper = next(t for t in fig.data if t.name == "Expected + 3 sd")
    assert list(upper.y) == [6.0, 6.0, 6.0]


def test_freshness_seconds():
    now = pd.Timestamp("2026-12-02 12:00:30", tz="UTC")
    assert an.freshness_seconds(pd.Timestamp("2026-12-02 12:00:00", tz="UTC"), now) == 30
    assert an.freshness_seconds(None, now) is None


def test_age_text():
    assert an.age_text(None) == "n/a"
    assert an.age_text(45) == "45 s ago"
    assert an.age_text(12 * 60 + 5) == "12 min ago"
    assert an.age_text(5 * 3600 + 1440) == "5.4 h ago"
    assert an.age_text(3 * 86400 + 10) == "3 days ago"
