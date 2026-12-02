import pandas as pd

from cityflow.dashboard.db import wall_clock


def test_wall_clock_keeps_clock_reading():
    stored = pd.Series(pd.to_datetime(["2025-01-05 08:00:00+00:00", "2024-07-04 23:00:00+00:00"]))
    out = wall_clock(stored)
    assert out.dt.tz is None
    assert list(out.dt.hour) == [8, 23]
    assert out.iloc[0] == pd.Timestamp("2025-01-05 08:00:00")
