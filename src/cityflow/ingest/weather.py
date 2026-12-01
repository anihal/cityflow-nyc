"""Hourly weather for Central Park, NYC. Output columns: ``ts, temp_c, precip_mm, snow_mm``.

Primary source: NOAA NCEI Local Climatological Data v2 through the Access Data Service API v1,
https://www.ncei.noaa.gov/access/services/data/v1 with ``dataset=local-climatological-data-v2``
and station ``USW00094728`` (Central Park). The older ``local-climatological-data`` dataset
(station id ``72505394728``) stops at 2025-08-25; v2 gives the same values on the same clock.

LCD rules this module applies:
- Keep routine hourly reports (``REPORT_TYPE`` ``FM-15``, observed at hh:51).
- ``DATE`` is Local Standard Time (UTC-5 all year). Convert it to New York wall-clock time,
  the same clock as the TLC timestamps, then floor to the hour.
- ``HourlyPrecipitation`` "T" (trace) is 0. A trailing "s" (suspect) flag is dropped.
- A blank ``HourlyPrecipitation`` is 0 when ``HourlyPresentWeatherType`` has no precipitation
  code, else missing (NaN). From 2025-09, v2 writes blank, not "0.0", for dry hours.
  Limitation: a real sensor gap in a dry hour also becomes 0.
- LCD has no hourly snowfall. ``snow_mm`` is the hour's precipitation (liquid water
  equivalent) when ``HourlyPresentWeatherType`` reports snow ("SN"), else 0.

Fallback: when NOAA fails or returns no rows, the Open-Meteo historical archive API
(https://archive-api.open-meteo.com/v1/archive) at lat 40.7789, lon -73.9692, hourly
``temperature_2m, precipitation, snowfall`` in ``America/New_York`` time. Open-Meteo gives
snowfall in cm of snow; ``snow_mm`` = cm / 0.7 (Open-Meteo's water-equivalent rule: 7 cm = 10 mm).
Open-Meteo is modelled reanalysis data, not the station record.
"""

from __future__ import annotations

import io
import logging
from datetime import date
from pathlib import Path

import pandas as pd
import requests

from cityflow.ingest.common import TIMEOUT, finish, make_session, part_path

log = logging.getLogger(__name__)

COLUMNS = ["ts", "temp_c", "precip_mm", "snow_mm"]
TZ = "America/New_York"

NOAA_URL = "https://www.ncei.noaa.gov/access/services/data/v1"
NOAA_DATASET = "local-climatological-data-v2"
NOAA_STATION = "USW00094728"  # Central Park, GHCN id
NOAA_DATA_TYPES = "HourlyDryBulbTemperature,HourlyPrecipitation,HourlyPresentWeatherType"

OPEN_METEO_URL = "https://archive-api.open-meteo.com/v1/archive"
CENTRAL_PARK_LAT = 40.7789
CENTRAL_PARK_LON = -73.9692

_NUMBER = r"(-?\d+(?:\.\d+)?)"
# METAR present-weather codes that mean precipitation is falling.
_PRECIP_CODES = r"RA|SN|DZ|PL|GR|GS|SG|IC|UP"


def _hourly(df: pd.DataFrame) -> pd.DataFrame:
    """Collapse to one row per hour (DST fall-back repeats one wall-clock hour)."""
    out = (
        df.groupby("ts", as_index=False)
        .agg(temp_c=("temp_c", "mean"), precip_mm=("precip_mm", "max"), snow_mm=("snow_mm", "max"))
        .sort_values("ts")
        .reset_index(drop=True)
    )
    return out[COLUMNS]


def parse_lcd(text: str) -> pd.DataFrame:
    """Parse an LCD CSV (metric units) into hourly ``ts, temp_c, precip_mm, snow_mm``."""
    raw = pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False)
    if raw.empty:
        return pd.DataFrame({c: pd.Series(dtype="float64") for c in COLUMNS})
    raw = raw[raw["REPORT_TYPE"].str.strip() == "FM-15"]

    lst = pd.to_datetime(raw["DATE"])
    wall = (
        (lst + pd.Timedelta(hours=5)).dt.tz_localize("UTC").dt.tz_convert(TZ).dt.tz_localize(None)
    )
    temp = pd.to_numeric(raw["HourlyDryBulbTemperature"].str.extract(_NUMBER)[0])
    precip_raw = raw["HourlyPrecipitation"].str.strip()
    precip = pd.to_numeric(precip_raw.str.extract(_NUMBER)[0])
    precip = precip.mask(precip_raw.str.upper().str.startswith("T"), 0.0)
    weather = raw.get("HourlyPresentWeatherType", pd.Series("", index=raw.index)).fillna("")
    wet = weather.str.contains(_PRECIP_CODES, regex=True)
    precip = precip.mask((precip_raw == "") & ~wet, 0.0)
    is_snow = weather.str.contains("SN", regex=False)
    snow = precip.where(is_snow, 0.0)

    df = pd.DataFrame(
        {"ts": wall.dt.floor("h"), "temp_c": temp, "precip_mm": precip, "snow_mm": snow}
    )
    return _hourly(df)


def parse_open_meteo(payload: dict) -> pd.DataFrame:
    """Parse an Open-Meteo archive JSON response into hourly ``ts, temp_c, precip_mm, snow_mm``."""
    hourly = payload["hourly"]
    snow_cm = pd.Series(hourly["snowfall"], dtype="float64")
    df = pd.DataFrame(
        {
            "ts": pd.to_datetime(hourly["time"]),
            "temp_c": pd.Series(hourly["temperature_2m"], dtype="float64"),
            "precip_mm": pd.Series(hourly["precipitation"], dtype="float64"),
            "snow_mm": snow_cm / 0.7,
        }
    )
    return _hourly(df)


def fetch_noaa_lcd(start_date: str, end_date: str, *, session=None) -> pd.DataFrame:
    """Fetch NOAA LCD hourly rows for Central Park, dates "YYYY-MM-DD" inclusive."""
    session = session or make_session()
    params = {
        "dataset": NOAA_DATASET,
        "stations": NOAA_STATION,
        "startDate": f"{start_date}T00:00:00",
        "endDate": f"{end_date}T23:59:59",
        "dataTypes": NOAA_DATA_TYPES,
        "units": "metric",
        "format": "csv",
    }
    resp = session.get(NOAA_URL, params=params, timeout=TIMEOUT)
    resp.raise_for_status()
    return parse_lcd(resp.text)


def fetch_open_meteo(start_date: str, end_date: str, *, session=None) -> pd.DataFrame:
    """Fetch Open-Meteo archive hourly rows for Central Park, dates "YYYY-MM-DD" inclusive."""
    session = session or make_session()
    params = {
        "latitude": CENTRAL_PARK_LAT,
        "longitude": CENTRAL_PARK_LON,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,snowfall",
        "timezone": TZ,
    }
    resp = session.get(OPEN_METEO_URL, params=params, timeout=TIMEOUT)
    resp.raise_for_status()
    return parse_open_meteo(resp.json())


def weather_path(year: int, raw_dir: Path) -> Path:
    return Path(raw_dir) / "weather" / f"central_park_{year:04d}.csv"


def download_weather(year: int, raw_dir: Path, *, session=None) -> Path:
    """Write one year of hourly weather to `raw/weather/central_park_{YYYY}.csv`.

    A year that is still in progress stops at today; delete the file to refresh it later.
    """
    dest = weather_path(year, raw_dir)
    if dest.exists():
        log.info("skip existing %s", dest)
        return dest
    session = session or make_session()
    start = f"{year:04d}-01-01"
    end = min(date(year, 12, 31), date.today()).isoformat()

    try:
        df = fetch_noaa_lcd(start, end, session=session)
        source = "noaa-lcd"
    except (requests.RequestException, ValueError, KeyError) as exc:
        log.warning("NOAA LCD failed for %d (%s); use Open-Meteo", year, exc)
        df = None
    if df is None or df.empty:
        if df is not None:
            log.warning("NOAA LCD returned no rows for %d; use Open-Meteo", year)
        df = fetch_open_meteo(start, end, session=session)
        source = "open-meteo"
    if df.empty:
        raise RuntimeError(f"no weather rows for {year}")

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = part_path(dest)
    try:
        df.to_csv(part, index=False, date_format="%Y-%m-%d %H:%M:%S")
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    log.info("weather %d: %d hourly rows from %s", year, len(df), source)
    return finish(part, dest)
