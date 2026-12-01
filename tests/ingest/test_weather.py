from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
import requests

from cityflow.ingest.weather import (
    COLUMNS,
    download_weather,
    parse_lcd,
    parse_open_meteo,
)

from .fakes import FakeResponse, FakeSession

FIXTURES = Path(__file__).parent / "fixtures"


def test_weather_parses_hourly():
    df = parse_lcd((FIXTURES / "lcd_sample.csv").read_text())

    assert list(df.columns) == COLUMNS == ["ts", "temp_c", "precip_mm", "snow_mm"]
    # Real LCD v2 rows. Only routine hourly (FM-15) rows; observation at :51 floors to the hour.
    # Hand-made rows test the parser: the "2.2s" suspect flag on 23:51, and the two blank
    # precipitation rows on 2024-07-01 13:51 (dry -> 0) and 14:51 (raining -> NaN).
    assert df["ts"].dt.strftime("%Y-%m-%d %H:%M").tolist() == [
        "2024-01-06 13:00",
        "2024-01-06 14:00",
        "2024-01-06 15:00",
        "2024-01-06 16:00",
        "2024-01-06 17:00",
        "2024-01-06 23:00",
        "2024-07-01 13:00",  # 12:51 LST = 13:51 EDT
        "2024-07-01 14:00",
        "2024-07-01 15:00",
    ]
    assert df["temp_c"].tolist() == [2.8, 2.8, 1.7, 1.1, 1.7, 2.2, 26.1, 26.7, 25.0]
    precip = df["precip_mm"].tolist()
    assert precip[:8] == [0.0, 0.0, 0.3, 0.8, 1.5, 0.0, 0.0, 0.0]  # "T" -> 0, dry blank -> 0
    assert pd.isna(precip[8])  # blank while raining stays missing
    assert df["snow_mm"].tolist() == [0.0, 0.0, 0.3, 0.8, 1.5, 0.0, 0.0, 0.0, 0.0]


def test_weather_parses_open_meteo():
    payload = json.loads((FIXTURES / "open_meteo_sample.json").read_text())
    df = parse_open_meteo(payload)

    assert list(df.columns) == COLUMNS
    assert df["ts"].tolist() == list(
        pd.to_datetime(["2024-01-06 15:00", "2024-01-06 16:00", "2024-01-06 17:00"])
    )
    assert df["temp_c"].iloc[:2].tolist() == [1.7, 1.1]
    assert pd.isna(df["temp_c"].iloc[2])
    assert df["precip_mm"].tolist() == [0.5, 1.4, 0.0]
    # snowfall cm -> water equivalent mm (divide cm by 0.7)
    assert df["snow_mm"].round(3).tolist() == [0.5, 1.0, 0.0]


def test_download_weather_uses_noaa(tmp_path):
    session = FakeSession([FakeResponse((FIXTURES / "lcd_sample.csv").read_text())])
    out = download_weather(2024, tmp_path, session=session)

    assert out == tmp_path / "weather" / "central_park_2024.csv"
    url, kw = session.calls[0]
    assert "ncei.noaa.gov/access/services/data/v1" in url
    assert kw["params"]["dataset"] == "local-climatological-data-v2"
    assert kw["params"]["stations"] == "USW00094728"
    assert kw["params"]["units"] == "metric"
    df = pd.read_csv(out)
    assert list(df.columns) == COLUMNS
    assert len(df) == 9


def test_download_weather_falls_back_to_open_meteo(tmp_path):
    header_only = (FIXTURES / "lcd_sample.csv").read_text().splitlines()[0] + "\n"
    payload = json.loads((FIXTURES / "open_meteo_sample.json").read_text())
    session = FakeSession([FakeResponse(header_only), FakeResponse(payload)])

    out = download_weather(2024, tmp_path, session=session)

    assert "archive-api.open-meteo.com" in session.calls[1][0]
    params = session.calls[1][1]["params"]
    assert (params["latitude"], params["longitude"]) == (40.7789, -73.9692)
    assert (params["start_date"], params["end_date"]) == ("2024-01-01", "2024-12-31")
    assert len(pd.read_csv(out)) == 3


def test_download_weather_falls_back_on_http_error(tmp_path):
    payload = json.loads((FIXTURES / "open_meteo_sample.json").read_text())
    session = FakeSession([requests.ConnectionError("down"), FakeResponse(payload)])
    out = download_weather(2024, tmp_path, session=session)
    assert len(pd.read_csv(out)) == 3


def test_download_weather_skips_existing(tmp_path):
    dest = tmp_path / "weather" / "central_park_2024.csv"
    dest.parent.mkdir(parents=True)
    dest.write_text("ts,temp_c,precip_mm,snow_mm\n")
    session = FakeSession([])
    assert download_weather(2024, tmp_path, session=session) == dest
    assert session.calls == []


@pytest.mark.network
def test_noaa_lcd_live_one_day():
    session = requests.Session()
    from cityflow.ingest.weather import fetch_noaa_lcd

    df = fetch_noaa_lcd("2024-01-06", "2024-01-06", session=session)
    assert len(df) >= 20
