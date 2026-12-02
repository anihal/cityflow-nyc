from datetime import date

from cityflow.context.holidays import holiday_table


def _by_date(years):
    df = holiday_table(years)
    return dict(zip(df["date"], df["name"], strict=True))


def test_holidays_2025_has_thanksgiving():
    df = holiday_table([2025])
    assert list(df.columns) == ["date", "name"]
    assert _by_date([2025])[date(2025, 11, 27)] == "Thanksgiving Day"


def test_holidays_2024_fixed_and_floating():
    by_date = _by_date([2024])
    assert by_date[date(2024, 1, 15)] == "Martin Luther King Jr. Day"
    assert by_date[date(2024, 5, 27)] == "Memorial Day"
    assert by_date[date(2024, 7, 4)] == "Independence Day"
    assert by_date[date(2024, 12, 25)] == "Christmas Day"
    assert len(by_date) == 11  # no holiday falls on a weekend in 2024


def test_holidays_add_observed_day():
    by_date = _by_date([2021])
    # 2021-07-04 is a Sunday; the federal day off is Monday 2021-07-05.
    assert by_date[date(2021, 7, 4)] == "Independence Day"
    assert by_date[date(2021, 7, 5)] == "Independence Day (observed)"
    # 2022-01-01 is a Saturday: the day off is 2021-12-31, which belongs to 2021.
    assert by_date[date(2021, 12, 31)] == "New Year's Day (observed)"
    assert all(d.year == 2021 for d in by_date)
