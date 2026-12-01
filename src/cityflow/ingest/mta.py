"""MTA subway hourly ridership from the data.ny.gov Socrata API (SODA 2.x).

Datasets (one per year range, same columns):
- ``wujg-7c2s`` "MTA Subway Hourly Ridership: 2020-2024"
- ``5wq4-mkjj`` "MTA Subway Hourly Ridership: Beginning 2025"

The source rows split each station-hour by ``payment_method`` and ``fare_class_category``
(about 2.2 million rows a month). The query sums ``ridership`` and ``transfers`` per station
complex and hour on the server (about 320 thousand rows a month) and pages with
``$limit``/``$offset`` until a page comes back empty.

Set ``SOCRATA_APP_TOKEN`` to send an app token and get higher rate limits.
"""

from __future__ import annotations

import csv
import logging
import os
from pathlib import Path

from cityflow.ingest.common import TIMEOUT, finish, make_session, part_path

log = logging.getLogger(__name__)

SOCRATA_URL = "https://data.ny.gov/resource/{dataset}.json"
DATASETS = {  # first year covered -> dataset id
    2020: "wujg-7c2s",
    2025: "5wq4-mkjj",
}
GROUP_COLUMNS = [
    "transit_timestamp",
    "transit_mode",
    "station_complex_id",
    "station_complex",
    "borough",
    "latitude",
    "longitude",
]
COLUMNS = [*GROUP_COLUMNS, "ridership", "transfers"]
PAGE_SIZE = 50_000


def dataset_id(year: int) -> str:
    """Return the Socrata dataset id that holds `year`."""
    if year < min(DATASETS):
        raise ValueError(f"no hourly ridership dataset for {year} (data starts 2020)")
    return DATASETS[max(first for first in DATASETS if first <= year)]


def _where(year: int, month: int) -> str:
    next_y, next_m = (year + 1, 1) if month == 12 else (year, month + 1)
    return (
        f"transit_timestamp >= '{year:04d}-{month:02d}-01T00:00:00' AND "
        f"transit_timestamp < '{next_y:04d}-{next_m:02d}-01T00:00:00'"
    )


def ridership_path(year: int, month: int, raw_dir: Path) -> Path:
    return Path(raw_dir) / "mta_ridership" / f"{year:04d}-{month:02d}.csv"


def download_ridership(
    year: int, month: int, raw_dir: Path, *, session=None, page_size: int = PAGE_SIZE
) -> Path:
    """Download one month of station-hour ridership to `raw/mta_ridership/{YYYY}-{MM}.csv`."""
    dest = ridership_path(year, month, raw_dir)
    if dest.exists():
        log.info("skip existing %s", dest)
        return dest
    session = session or make_session()
    url = SOCRATA_URL.format(dataset=dataset_id(year))
    headers = {}
    if token := os.environ.get("SOCRATA_APP_TOKEN"):
        headers["X-App-Token"] = token
    base_params = {
        "$select": ", ".join(
            [*GROUP_COLUMNS, "sum(ridership) AS ridership", "sum(transfers) AS transfers"]
        ),
        "$where": _where(year, month),
        "$group": ", ".join(GROUP_COLUMNS),
        "$order": "transit_timestamp, station_complex_id, transit_mode",
        "$limit": page_size,
    }

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = part_path(dest)
    rows = 0
    try:
        with part.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
            writer.writeheader()
            offset = 0
            while True:
                params = {**base_params, "$offset": offset}
                resp = session.get(url, params=params, headers=headers, timeout=TIMEOUT)
                resp.raise_for_status()
                page = resp.json()
                if not page:
                    break
                writer.writerows(page)
                rows += len(page)
                offset += len(page)
                log.info("mta %04d-%02d: %d rows", year, month, rows)
        if rows == 0:
            raise RuntimeError(f"no MTA ridership rows for {year:04d}-{month:02d} in {url}")
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    return finish(part, dest)
