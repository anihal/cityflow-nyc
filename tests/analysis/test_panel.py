from datetime import date

import pandas as pd

from cityflow.analysis.panel import assemble_panel


def _daily(rows):
    return pd.DataFrame(
        rows,
        columns=[
            "zone_id",
            "date",
            "service",
            "trips",
            "avg_duration_min",
            "avg_fare",
            "cbd_fee_total",
        ],
    )


def _zones():
    return pd.DataFrame({"zone_id": [1, 2, 3], "in_cbd": [True, False, False]})


def _subway():
    return pd.DataFrame({"zone_id": [1], "date": [date(2025, 1, 4)], "subway_entries": [500]})


def test_panel_post_flag():
    daily = _daily(
        [
            (1, date(2025, 1, 4), "yellow", 10, 12.0, 15.0, 0.0),
            (1, date(2025, 1, 5), "yellow", 8, 11.0, 16.0, 6.0),
            (2, date(2025, 1, 5), "green", 3, 9.0, 12.0, 0.0),
            (2, date(2025, 1, 4), "fhvhv", 30, 20.0, 25.0, 0.0),
        ]
    )
    panel = assemble_panel(daily, _subway(), _zones())

    # Dense grid: 3 zones x 2 dates x 3 services.
    assert len(panel) == 18
    post = panel.drop_duplicates("date").set_index("date")["post"]
    assert not post[date(2025, 1, 4)]
    assert post[date(2025, 1, 5)]  # CONGESTION_PRICING_START is inclusive

    in_cbd = panel.drop_duplicates("zone_id").set_index("zone_id")["in_cbd"]
    assert in_cbd.to_dict() == {1: True, 2: False, 3: False}

    # Missing zone-day-service cells have 0 trips and no averages.
    cell = panel[(panel.zone_id == 3) & (panel.service == "yellow")]
    assert (cell.trips == 0).all()
    assert cell.avg_duration_min.isna().all()

    # Weeks start on Monday: 2025-01-04 (Sat) and 2025-01-05 (Sun) share week 2024-12-30.
    assert set(panel.week) == {date(2024, 12, 30)}

    # Subway entries: 0 for zones without a row on a loaded subway date, NaN on other dates.
    sub = panel.drop_duplicates(["zone_id", "date"]).set_index(["zone_id", "date"])
    assert sub.loc[(1, date(2025, 1, 4)), "subway_entries"] == 500
    assert sub.loc[(2, date(2025, 1, 4)), "subway_entries"] == 0
    assert pd.isna(sub.loc[(1, date(2025, 1, 5)), "subway_entries"])


def test_panel_keeps_only_months_with_all_services():
    daily = _daily(
        [
            (1, date(2024, 12, 31), "yellow", 10, 12.0, 15.0, 0.0),
            (1, date(2024, 12, 31), "green", 1, 12.0, 15.0, 0.0),
            (1, date(2024, 12, 31), "fhvhv", 40, 12.0, 15.0, 0.0),
            # January has only yellow: the month is not loaded yet for green and fhvhv.
            (1, date(2025, 1, 5), "yellow", 8, 11.0, 16.0, 6.0),
        ]
    )
    panel = assemble_panel(daily, _subway(), _zones())
    assert set(panel.date) == {date(2024, 12, 31)}
