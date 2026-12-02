from datetime import UTC, date, datetime

import pandas as pd
import plotly.graph_objects as go
import pytest

from cityflow.dashboard import demand

SERVICES = ["yellow", "fhvhv"]
START, END = date(2025, 1, 1), date(2025, 1, 31)


# --- SQL builders: values go to params, never into the SQL text ---------------------------


def _no_literals(sql: str) -> None:
    for literal in ("2025", "yellow", "fhvhv", "Manhattan", "Brooklyn"):
        assert literal not in sql


def test_date_bounds_are_utc_and_end_exclusive():
    lo, hi = demand.date_bounds(START, END)
    assert lo == datetime(2025, 1, 1, tzinfo=UTC)
    assert hi == datetime(2025, 2, 1, tzinfo=UTC)


def test_zone_totals_sql_params():
    sql, params = demand.zone_totals_sql(START, END, SERVICES)
    _no_literals(sql)
    assert sql.count("%s") == len(params) == 3
    assert params == (
        datetime(2025, 1, 1, tzinfo=UTC),
        datetime(2025, 2, 1, tzinfo=UTC),
        ["yellow", "fhvhv"],
    )
    assert "LEFT JOIN" in sql  # zones with no trips still appear on the map


@pytest.mark.parametrize(
    "builder",
    [demand.hour_dow_sql, demand.daily_sql, demand.cbd_daily_sql],
)
def test_range_builders_put_dates_and_services_in_params(builder):
    sql, params = builder(START, END, SERVICES)
    _no_literals(sql)
    assert sql.count("%s") == len(params)
    assert datetime(2025, 1, 1, tzinfo=UTC) in params
    assert datetime(2025, 2, 1, tzinfo=UTC) in params
    assert ["yellow", "fhvhv"] in params


@pytest.mark.parametrize(
    ("area", "value"),
    [("Manhattan CBD", True), ("Outside CBD", False), ("Brooklyn", "Brooklyn")],
)
def test_area_filter_goes_to_params(area, value):
    sql, params = demand.daily_sql(START, END, SERVICES, area=area)
    _no_literals(sql)
    assert "JOIN zones" in sql
    assert params[-1] == value
    assert sql.count("%s") == len(params)


def test_all_nyc_area_skips_zone_join():
    sql, params = demand.hour_dow_sql(START, END, SERVICES, area=demand.ALL_NYC)
    assert "JOIN zones" not in sql
    assert len(params) == 3


def test_monthly_by_service_sql_params():
    sql, params = demand.monthly_by_service_sql(SERVICES)
    _no_literals(sql)
    assert params == (["yellow", "fhvhv"],)


def test_monthly_by_service_area_param():
    sql, params = demand.monthly_by_service_sql(SERVICES, area="Manhattan CBD")
    assert params == (["yellow", "fhvhv"], True)
    assert sql.count("%s") == 2


def test_unknown_service_or_area_is_rejected():
    with pytest.raises(ValueError, match="service"):
        demand.daily_sql(START, END, ["yellow", "x'; DROP TABLE zones; --"])
    with pytest.raises(ValueError, match="service"):
        demand.daily_sql(START, END, [])
    with pytest.raises(ValueError, match="area"):
        demand.daily_sql(START, END, SERVICES, area="Atlantis")
    with pytest.raises(ValueError, match="date"):
        demand.daily_sql(END, START, SERVICES)


# --- Shapers -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("n", "text"),
    [(0, "0"), (1234, "1,234"), (361_157_629, "361.2 M"), (2_500_000_000, "2.5 B")],
)
def test_human_count(n, text):
    assert demand.human_count(n) == text


@pytest.mark.parametrize(
    ("min_ts", "max_ts", "expected"),
    [
        # April ends on its last hour: April is the last full month.
        ("2024-01-01 00:00", "2025-04-30 23:00", (date(2025, 4, 1), date(2025, 4, 30))),
        # May is partly loaded: fall back to April.
        ("2024-01-01 00:00", "2025-05-12 07:00", (date(2025, 4, 1), date(2025, 4, 30))),
        # Only a partial month loaded: use what there is.
        ("2025-05-03 00:00", "2025-05-12 07:00", (date(2025, 5, 3), date(2025, 5, 12))),
    ],
)
def test_last_full_month(min_ts, max_ts, expected):
    got = demand.last_full_month(pd.Timestamp(min_ts), pd.Timestamp(max_ts))
    assert got == expected


def test_shape_zone_totals_fills_missing_and_per_day():
    df = pd.DataFrame(
        {
            "zone_id": [1, 2, 3],
            "zone": ["A", "B", "C"],
            "borough": ["Manhattan", "Queens", "Bronx"],
            "in_cbd": [True, False, False],
            "pickups": [310, None, 620],
            "dropoffs": [31, None, 62],
        }
    )
    out = demand.shape_zone_totals(df, START, END)  # 31 days
    assert out["pickups"].tolist() == [620, 310, 0]  # sorted, missing -> 0
    assert out["pickups_per_day"].tolist() == [20.0, 10.0, 0.0]
    assert out["dropoffs_per_day"].tolist() == [2.0, 1.0, 0.0]
    assert out["share_pct"].round(2).tolist() == [66.67, 33.33, 0.0]
    assert out["rank"].tolist() == [1, 2, 3]


def test_hour_dow_matrix_averages_per_weekday():
    # 2025-01-01 .. 2025-01-14 has two of every weekday.
    df = pd.DataFrame({"dow": [1, 1, 7], "hour": [8, 9, 23], "pickups": [200, 40, 10]})
    m = demand.hour_dow_matrix(df, date(2025, 1, 1), date(2025, 1, 14))
    assert m.shape == (7, 24)
    assert list(m.index) == ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    assert m.loc["Mon", 8] == 100.0
    assert m.loc["Mon", 9] == 20.0
    assert m.loc["Sun", 23] == 5.0
    assert m.loc["Tue", 0] == 0.0


def test_hour_dow_matrix_counts_partial_weeks():
    # 2025-01-01 is a Wednesday; three days: Wed, Thu, Fri once each, no Monday.
    df = pd.DataFrame({"dow": [3], "hour": [12], "pickups": [30]})
    m = demand.hour_dow_matrix(df, date(2025, 1, 1), date(2025, 1, 3))
    assert m.loc["Wed", 12] == 30.0
    assert m.loc["Mon"].isna().all()  # no Monday in range


def test_daily_frame_pivots_services_and_total():
    df = pd.DataFrame(
        {
            "day": [date(2025, 1, 1), date(2025, 1, 1), date(2025, 1, 2)],
            "service": ["yellow", "fhvhv", "yellow"],
            "pickups": [10, 30, 5],
        }
    )
    out = demand.daily_frame(df)
    assert list(out.columns) == ["yellow", "fhvhv", "total"]
    assert out.loc[pd.Timestamp("2025-01-02"), "fhvhv"] == 0
    assert out["total"].tolist() == [40, 5]


def test_monthly_frame_pivots_in_service_order():
    df = pd.DataFrame(
        {
            "month": [date(2025, 1, 1), date(2025, 1, 1), date(2024, 12, 1)],
            "service": ["fhvhv", "green", "fhvhv"],
            "pickups": [100, 3, 90],
        }
    )
    out = demand.monthly_frame(df)
    assert list(out.columns) == ["green", "fhvhv"]
    assert list(out.index) == [pd.Timestamp("2024-12-01"), pd.Timestamp("2025-01-01")]
    assert out.loc[pd.Timestamp("2024-12-01"), "green"] == 0


def test_cbd_frame_and_index_to_baseline():
    days = pd.date_range("2025-01-01", "2025-01-08").date
    df = pd.DataFrame(
        {
            "day": list(days) * 2,
            "in_cbd": [True] * 8 + [False] * 8,
            "pickups": [10, 10, 10, 10, 20, 20, 20, 20] + [100] * 8,
        }
    )
    frame = demand.cbd_frame(df)
    assert list(frame.columns) == ["Manhattan CBD", "Outside CBD"]
    idx = demand.index_to_baseline(frame, before=date(2025, 1, 5))
    assert idx["Manhattan CBD"].tolist() == [100.0] * 4 + [200.0] * 4
    assert idx["Outside CBD"].tolist() == [100.0] * 8


def test_index_to_baseline_without_pre_period_uses_first_rows():
    frame = pd.DataFrame(
        {"Manhattan CBD": [5.0, 10.0]}, index=pd.to_datetime(["2025-03-01", "2025-03-02"])
    )
    idx = demand.index_to_baseline(frame, before=date(2025, 1, 5), fallback_days=1)
    assert idx["Manhattan CBD"].tolist() == [100.0, 200.0]


# --- Figures -------------------------------------------------------------------------------


def _zones():
    return demand.shape_zone_totals(
        pd.DataFrame(
            {
                "zone_id": [43, 161],
                "zone": ["Central Park", "Midtown Center"],
                "borough": ["Manhattan", "Manhattan"],
                "in_cbd": [False, True],
                "pickups": [310, 3100],
                "dropoffs": [300, 3000],
            }
        ),
        START,
        END,
    )


def test_zone_choropleth_outlines_cbd():
    gj = {"type": "FeatureCollection", "features": []}
    fig = demand.zone_choropleth(_zones(), gj, log_color=True)
    assert isinstance(fig, go.Figure)
    assert len(fig.data) == 2
    assert list(fig.data[1].locations) == [161]  # CBD outline trace


def test_figures_build_from_small_frames():
    days = pd.date_range("2025-01-01", periods=10).date
    daily = demand.daily_frame(
        pd.DataFrame({"day": days, "service": "yellow", "pickups": range(10)})
    )
    assert isinstance(demand.daily_lines(daily, rolling_days=7), go.Figure)
    cbd = demand.cbd_frame(
        pd.DataFrame({"day": list(days) * 2, "in_cbd": [True] * 10 + [False] * 10, "pickups": 1})
    )
    fig = demand.cbd_lines(cbd, mark=date(2025, 1, 5))
    assert isinstance(fig, go.Figure)
    m = demand.hour_dow_matrix(pd.DataFrame({"dow": [1], "hour": [8], "pickups": [10]}), START, END)
    assert isinstance(demand.hour_dow_heatmap(m), go.Figure)
    monthly = demand.monthly_frame(
        pd.DataFrame({"month": [date(2025, 1, 1)], "service": ["yellow"], "pickups": [5]})
    )
    assert isinstance(demand.monthly_bars(monthly), go.Figure)
    assert isinstance(demand.top_zones_bar(_zones(), n=1), go.Figure)
