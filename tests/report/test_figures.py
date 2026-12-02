import json
import math

import pandas as pd
import pytest

pytest.importorskip("matplotlib")

from cityflow.report import figures

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _is_png(path):
    return path.exists() and path.read_bytes()[:8] == PNG_MAGIC


def hour_dow():
    return pd.DataFrame(
        [(d, h, 1000.0 + 50 * h + 10 * d) for d in range(1, 8) for h in range(24)],
        columns=["dow", "hour", "avg_pickups"],
    )


def cbd_weekly():
    weeks = pd.date_range("2024-12-02", periods=8, freq="W-MON")
    rows = []
    for i, w in enumerate(weeks):
        for in_cbd, base in ((True, 1_500_000), (False, 3_500_000)):
            days = 3 if i == len(weeks) - 1 else 7  # last week is partial
            rows.append((w, in_cbd, base - 10_000 * i, days))
    return pd.DataFrame(rows, columns=["week", "in_cbd", "pickups", "days"])


def did():
    return pd.DataFrame(
        {
            "metric": ["log_trips_all", "avg_duration_min_all", "log_trips_all_placebo"],
            "estimate": [-0.12, 1.5, 0.01],
            "std_error": [0.02, 0.4, 0.02],
            "pre_in": [3.1, 15.0, 3.1],
            "pre_out": [2.0, 18.0, 2.0],
            "post_in": [2.9, 16.0, 3.1],
            "post_out": [2.0, 18.0, 2.0],
        }
    )


def weather():
    return pd.DataFrame(
        {
            "factor": ["rain", "snow", "holiday"] * 2,
            "metric": ["log_pickups"] * 3 + ["avg_duration_min"] * 3,
            "estimate": [0.09, -0.02, 0.04, -0.12, 0.18, -0.64],
            "std_error": [0.01, 0.04, 0.06, 0.09, 0.69, 0.35],
            "n": [921932] * 3 + [910087] * 3,
        }
    )


def forecast():
    return pd.DataFrame(
        {
            "model": ["gbt"] * 3 + ["baseline_last_week"] * 3,
            "horizon_h": [1, 2, 3] * 2,
            "eval_start": pd.Timestamp("2025-03-01", tz="UTC"),
            "mae": [2.0, 2.4, 2.8, 4.0, 4.0, 4.0],
            "mape": [0.20, 0.24, 0.28, 0.40, 0.40, 0.40],
        }
    )


def pipeline():
    return pd.DataFrame(
        {
            "job": ["clean_trips", "aggregate", "weather_effects"],
            "runs": [51, 54, 1],
            "failed": [0, 0, 0],
            "records_in": [418_895_268, 386_660_464, 958_372],
            "records_out": [401_485_645, 6_175_481, 6],
            "records_dropped": [17_409_623, 0, 0],
        }
    )


def totals():
    return pd.DataFrame(
        {
            "service": ["fhvhv", "green", "yellow"],
            "pickups": [300, 10, 50],
            "first_hour": pd.to_datetime(["2024-01-01 00:00"] * 3, utc=True),
            "last_hour": pd.to_datetime(["2025-04-30 23:00"] * 3, utc=True),
            "zones": [262, 250, 260],
        }
    )


def all_frames():
    return {
        "totals": totals(),
        "hour_dow": hour_dow(),
        "cbd_weekly": cbd_weekly(),
        "congestion_did": did(),
        "weather_effects": weather(),
        "forecast_metrics": forecast(),
        "pipeline_runs": pipeline(),
    }


@pytest.mark.parametrize(
    ("fn", "frame"),
    [
        (figures.plot_hour_dow, hour_dow),
        (figures.plot_cbd_weekly, cbd_weekly),
        (figures.plot_did, did),
        (figures.plot_weather, weather),
        (figures.plot_forecast, forecast),
        (figures.plot_pipeline, pipeline),
    ],
)
def test_plot_writes_png(tmp_path, fn, frame):
    out = fn(frame(), tmp_path / "sub" / "fig.png")
    assert _is_png(out)


def test_weather_plot_with_one_metric(tmp_path):
    df = weather()
    out = figures.plot_weather(df[df["metric"] == "log_pickups"], tmp_path / "w.png")
    assert _is_png(out)


def test_percent_effect_log_and_level():
    eff = figures.percent_effect(did(), base_col="pre_in").set_index("metric")
    assert eff.loc["log_trips_all", "pct"] == pytest.approx(math.expm1(-0.12) * 100)
    assert eff.loc["log_trips_all", "pct_lo"] == pytest.approx(
        math.expm1(-0.12 - 1.96 * 0.02) * 100
    )
    assert eff.loc["avg_duration_min_all", "pct"] == pytest.approx(1.5 / 15.0 * 100)
    assert eff.loc["avg_duration_min_all", "ci_hi"] == pytest.approx(1.5 + 1.96 * 0.4)


def test_percent_effect_without_base_is_nan_for_levels():
    eff = figures.percent_effect(weather())
    level = eff[eff["metric"] == "avg_duration_min"]
    assert level["pct"].isna().all()
    assert eff[eff["metric"] == "log_pickups"]["pct"].notna().all()


def test_full_weeks_drops_partial_week():
    out = figures.full_weeks(cbd_weekly())
    assert len(out) == 14
    assert set(out["area"]) == {"Manhattan CBD", "Rest of NYC"}
    assert out["week"].dt.tz is None


def test_build_results_keys_and_values():
    res = figures.build_results(all_frames())
    assert set(res) == {
        "generated_at",
        "congestion_pricing_start",
        "totals",
        "date_range",
        "congestion_did",
        "weather_effects",
        "forecast_metrics",
        "pipeline",
    }
    assert res["totals"]["pickups"] == 360
    assert res["totals"]["by_service"]["green"] == 10
    assert res["totals"]["zones"] == 262
    assert res["date_range"] == {
        "start": "2024-01-01T00:00:00",
        "end": "2025-04-30T23:00:00",
        "months": 16,
    }
    rain = next(
        r for r in res["weather_effects"] if r["factor"] == "rain" and r["metric"] == "log_pickups"
    )
    assert set(rain) >= {"estimate", "ci_lo", "ci_hi", "pct", "pct_lo", "pct_hi", "unit", "n"}
    assert rain["unit"] == "log"
    assert rain["pct"] == pytest.approx(math.expm1(0.09) * 100, abs=1e-4)
    gbt_h1 = next(r for r in res["forecast_metrics"] if r["model"] == "gbt" and r["horizon_h"] == 1)
    assert gbt_h1["mae_improvement_pct"] == pytest.approx(50.0)
    assert len(res["congestion_did"]) == 3
    json.dumps(res)  # serializable


def test_build_results_empty_tables():
    empty = {k: v.iloc[0:0] for k, v in all_frames().items()}
    res = figures.build_results(empty)
    assert res["totals"]["pickups"] == 0
    assert res["date_range"]["start"] is None
    assert res["congestion_did"] == []
    assert res["weather_effects"] == []
    assert res["forecast_metrics"] == []
    assert res["pipeline"] == []


def test_run_skips_empty_tables(tmp_path, caplog):
    frames = all_frames()
    frames["congestion_did"] = frames["congestion_did"].iloc[0:0]
    frames["forecast_metrics"] = frames["forecast_metrics"].iloc[0:0]
    sql_to_frame = {
        figures.SQL_TOTALS: "totals",
        figures.SQL_HOUR_DOW: "hour_dow",
        figures.SQL_CBD_WEEKLY: "cbd_weekly",
        figures.SQL_DID: "congestion_did",
        figures.SQL_WEATHER: "weather_effects",
        figures.SQL_FORECAST: "forecast_metrics",
        figures.SQL_PIPELINE: "pipeline_runs",
    }

    def fake_query(sql, params=None):
        return frames[sql_to_frame[sql]]

    out = tmp_path / "figures"
    results = tmp_path / "results.json"
    with caplog.at_level("INFO", logger="cityflow.report.figures"):
        written, summary = figures.run(out, results, q=fake_query)
    names = sorted(p.name for p in written)
    assert names == [
        "cbd_weekly.png",
        "demand_hour_dow.png",
        "pipeline_volumes.png",
        "weather_effects.png",
    ]
    assert all(_is_png(p) for p in written)
    assert not (out / "congestion_did.png").exists()
    assert "skip congestion_did" in caplog.text
    assert "skip forecast_error" in caplog.text
    assert json.loads(results.read_text())["congestion_did"] == []
    assert summary["forecast_metrics"] == []


def test_queries_pass_services_as_params():
    calls = []

    def fake_query(sql, params=None):
        calls.append((sql, params))
        return pd.DataFrame()

    figures.fetch_frames(fake_query)
    demand = [p for s, p in calls if "zone_hour_demand" in s]
    assert len(demand) == 3
    assert all(p == {"services": ["yellow", "green", "fhvhv"]} for p in demand)
