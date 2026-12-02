"""US federal holidays (5 U.S.C. 6103), computed in pure Python.

The table lists each holiday on its actual date. When a holiday falls on a Saturday or a
Sunday, the table also lists the federal day off (Friday before or Monday after) as
"<name> (observed)".

``holiday_rows`` needs only the standard library, so Spark jobs on Dataproc (no pandas on
the driver) can use it.
"""

from __future__ import annotations

from datetime import date, timedelta

MON, THU, SAT, SUN = 0, 3, 5, 6


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """Return the n-th `weekday` of the month; n = -1 is the last one."""
    if n > 0:
        first = date(year, month, 1)
        return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
    last = date(year + month // 12, month % 12 + 1, 1) - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def _holidays(year: int) -> list[tuple[date, str]]:
    days = [
        (date(year, 1, 1), "New Year's Day"),
        (_nth_weekday(year, 1, MON, 3), "Martin Luther King Jr. Day"),
        (_nth_weekday(year, 2, MON, 3), "Washington's Birthday"),
        (_nth_weekday(year, 5, MON, -1), "Memorial Day"),
        (date(year, 7, 4), "Independence Day"),
        (_nth_weekday(year, 9, MON, 1), "Labor Day"),
        (_nth_weekday(year, 10, MON, 2), "Columbus Day"),
        (date(year, 11, 11), "Veterans Day"),
        (_nth_weekday(year, 11, THU, 4), "Thanksgiving Day"),
        (date(year, 12, 25), "Christmas Day"),
    ]
    if year >= 2021:
        days.append((date(year, 6, 19), "Juneteenth National Independence Day"))
    observed = []
    for day, name in days:
        if day.weekday() == SAT:
            observed.append((day - timedelta(days=1), f"{name} (observed)"))
        elif day.weekday() == SUN:
            observed.append((day + timedelta(days=1), f"{name} (observed)"))
    return days + observed


def holiday_rows(years: list[int]) -> list[tuple[date, str]]:
    """Return sorted (date, name) tuples of US federal holidays in `years`."""
    wanted = set(years)
    # A holiday of the next year can have its observed day in this year (Jan 1 on a Saturday).
    return sorted(
        (day, name)
        for year in sorted(wanted | {y + 1 for y in wanted})
        for day, name in _holidays(year)
        if day.year in wanted
    )


def holiday_table(years: list[int]):
    """Return US federal holidays in `years` as a pandas DataFrame: ``date``, ``name``."""
    import pandas as pd

    return pd.DataFrame(holiday_rows(years), columns=["date", "name"])
