"""TLC trip record downloader.

Files come from the TLC CloudFront bucket that the "TLC Trip Record Data" page links to:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
"""

from __future__ import annotations

from pathlib import Path

from cityflow.config import TLC_SERVICES
from cityflow.ingest.common import download_file

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def _prefix(service: str) -> str:
    try:
        return TLC_SERVICES[service]
    except KeyError:
        raise ValueError(
            f"unknown TLC service {service!r}; expected one of {sorted(TLC_SERVICES)}"
        ) from None


def tlc_file_name(service: str, year: int, month: int) -> str:
    if not 1 <= month <= 12:
        raise ValueError(f"month out of range: {month}")
    return f"{_prefix(service)}_{year:04d}-{month:02d}.parquet"


def tlc_url(service: str, year: int, month: int) -> str:
    return f"{BASE_URL}/{tlc_file_name(service, year, month)}"


def tlc_path(service: str, year: int, month: int, raw_dir: Path) -> Path:
    return Path(raw_dir) / "tlc" / service / tlc_file_name(service, year, month)


def download_tlc(service: str, year: int, month: int, raw_dir: Path, *, session=None) -> Path:
    """Download one month of one service to `raw/tlc/{service}/{prefix}_{YYYY}-{MM}.parquet`."""
    return download_file(
        tlc_url(service, year, month), tlc_path(service, year, month, raw_dir), session=session
    )
