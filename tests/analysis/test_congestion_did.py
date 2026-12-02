from datetime import date

import numpy as np
import pandas as pd
import pytest

from cityflow.analysis import congestion_did
from cityflow.analysis.congestion_did import (
    DidResult,
    estimate,
    fee_check,
    placebo,
    run_all,
    same_season,
)


def test_did_recovers_known_effect(did_panel):
    res = estimate(did_panel, "log_trips", "fhvhv")
    assert isinstance(res, DidResult)
    assert res.metric == "log_trips_fhvhv"
    assert res.estimate == pytest.approx(0.2, abs=0.02)
    assert 0 < res.std_error < 0.02
    assert res.n_zones == 40


def test_did_all_services_and_other_metrics(did_panel):
    trips = estimate(did_panel, "log_trips", None)
    assert trips.metric == "log_trips_all"
    assert trips.estimate == pytest.approx(0.2, abs=0.02)

    duration = estimate(did_panel, "avg_duration_min", "yellow")
    assert duration.estimate == pytest.approx(2.0, abs=0.1)

    fare = estimate(did_panel, "avg_fare", "green")
    assert fare.estimate == pytest.approx(0.0, abs=0.1)

    subway = estimate(did_panel, "log_subway_entries", None)
    assert subway.metric == "log_subway_entries"
    assert subway.estimate == pytest.approx(0.2, abs=0.02)


def test_did_group_means(did_panel):
    res = estimate(did_panel, "log_trips", "yellow")
    df = did_panel[did_panel.service == "yellow"]
    y = np.log1p(df.trips)
    means = y.groupby([df.in_cbd, df.post]).mean()
    assert res.pre_in == pytest.approx(means[(True, False)])
    assert res.pre_out == pytest.approx(means[(False, False)])
    assert res.post_in == pytest.approx(means[(True, True)])
    assert res.post_out == pytest.approx(means[(False, True)])


def test_did_equals_two_by_two_when_balanced_and_week_aligned(make_did_panel):
    # Post starts on a Monday, so no week mixes pre and post days: on a balanced panel the
    # two-way fixed effects estimate equals the 2x2 difference of group means.
    panel = make_did_panel(post_start=date(2025, 1, 6), end=date(2025, 2, 2))
    res = estimate(panel, "log_trips", "fhvhv")
    two_by_two = (res.post_in - res.pre_in) - (res.post_out - res.pre_out)
    assert res.estimate == pytest.approx(two_by_two, abs=1e-9)


def test_did_drops_sparse_zones(did_panel):
    panel = did_panel.copy()
    sparse = panel.zone_id == 40
    panel.loc[sparse, "trips"] = 0
    res = estimate(panel, "log_trips", "fhvhv")
    assert res.n_zones == 39


def test_did_needs_all_four_groups(did_panel):
    pre_only = did_panel[~did_panel.post]
    with pytest.raises(ValueError, match="post"):
        estimate(pre_only, "log_trips", "fhvhv")


def test_did_unknown_metric(did_panel):
    with pytest.raises(ValueError, match="metric"):
        estimate(did_panel, "tips", None)


def test_placebo_finds_no_effect(did_panel):
    res = placebo(did_panel, "log_trips", "fhvhv", fake_start="2024-07-01")
    assert res.metric == "log_trips_fhvhv_placebo"
    assert abs(res.estimate) < 0.02
    # The placebo uses pre-period data only.
    assert res.n_obs == len(did_panel[(did_panel.service == "fhvhv") & ~did_panel.post])


def test_run_all_names(did_panel):
    results = run_all(did_panel, placebo_start="2024-07-01")
    names = {r.metric for r in results}
    assert "log_trips_fhvhv" in names
    assert "avg_fare_all" in names
    assert "log_subway_entries" in names
    assert "log_trips_all_placebo" in names
    assert len(names) == len(results)
    row = results[0].as_row()
    assert set(row) == {
        "metric",
        "estimate",
        "std_error",
        "pre_in",
        "pre_out",
        "post_in",
        "post_out",
    }


def test_run_all_skips_without_post_period(did_panel, capsys):
    results = run_all(did_panel[~did_panel.post])
    assert all(r.metric.endswith("_placebo") for r in results)
    assert "skip" in capsys.readouterr().out


def test_fee_check():
    panel = pd.DataFrame(
        {
            "in_cbd": [True, True, False, False],
            "post": [False, True, False, True],
            "trips": [100, 100, 50, 50],
            "cbd_fee_total": [0.0, 75.0, 0.0, 10.0],
        }
    )
    out = fee_check(panel).set_index(["in_cbd", "post"])
    assert out.loc[(True, True), "fee_per_trip"] == pytest.approx(0.75)
    assert out.loc[(True, False), "fee_per_trip"] == 0


def test_module_has_cli():
    assert callable(congestion_did.main)


def test_same_season_keeps_jan5_to_jun30_of_each_year():
    days = [
        date(2024, 1, 4),
        date(2024, 1, 5),
        date(2024, 6, 30),
        date(2024, 7, 1),
        date(2024, 12, 31),
        date(2025, 1, 5),
        date(2025, 3, 1),
        date(2025, 6, 30),
    ]
    panel = pd.DataFrame({"date": days, "trips": range(len(days))})
    kept = same_season(panel)["date"].tolist()
    assert kept == [
        date(2024, 1, 5),
        date(2024, 6, 30),
        date(2025, 1, 5),
        date(2025, 3, 1),
        date(2025, 6, 30),
    ]


def test_run_all_skips_green_by_service(did_panel):
    # Green cabs may not pick up in the CBD, so a green-only CBD estimate is noise.
    names = {r.metric for r in run_all(did_panel, placebo_start="2024-07-01")}
    assert not any("_green" in n for n in names)
    assert "log_trips_yellow" in names and "log_trips_all" in names


def test_write_results_replaces_old_rows():
    calls = []

    class Cur:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def executemany(self, sql, rows):
            calls.append(("many", sql, list(rows)))

    class Conn:
        def execute(self, sql, params=None):
            calls.append(("one", sql))

        def cursor(self):
            return Cur()

    res = DidResult("log_trips_all", -0.05, 0.01, 8.0, 7.0, 8.1, 7.2, 100, 10)
    assert congestion_did.write_results(Conn(), [res]) == 1
    assert calls[0] == ("one", "DELETE FROM congestion_did")
    assert calls[1][0] == "many"
