"""Shared helpers for the downloaders: HTTP session, atomic file download, month ranges."""

from __future__ import annotations

import logging
import os
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)

TIMEOUT = (30, 300)  # (connect, read) seconds
CHUNK = 1 << 20
USER_AGENT = "cityflow-ingest/0.1"


def make_session() -> requests.Session:
    """Return a session that retries on connection errors, 429 and 5xx responses."""
    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "HEAD"),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    session.headers["User-Agent"] = USER_AGENT
    return session


def part_path(dest: Path) -> Path:
    """Return the temporary path a download writes before it renames to `dest`."""
    return dest.with_suffix(dest.suffix + ".part")


def finish(part: Path, dest: Path) -> Path:
    """Rename a finished `.part` file to `dest` in one atomic step."""
    os.replace(part, dest)
    return dest


def download_file(url: str, dest: Path, *, session=None) -> Path:
    """Download `url` to `dest`. Skip when `dest` exists. Write `<dest>.part`, then rename."""
    dest = Path(dest)
    if dest.exists():
        log.info("skip existing %s", dest)
        return dest
    session = session or make_session()
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = part_path(dest)
    log.info("download %s -> %s", url, dest)
    try:
        with session.get(url, stream=True, timeout=TIMEOUT) as resp:
            resp.raise_for_status()
            with part.open("wb") as f:
                for chunk in resp.iter_content(chunk_size=CHUNK):
                    if chunk:
                        f.write(chunk)
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    return finish(part, dest)


def parse_month(value: str) -> tuple[int, int]:
    """Parse "YYYY-MM" into (year, month)."""
    try:
        year_s, month_s = value.split("-")
        year, month = int(year_s), int(month_s)
    except ValueError as exc:
        raise ValueError(f"expected YYYY-MM, got {value!r}") from exc
    if not 1 <= month <= 12:
        raise ValueError(f"month out of range in {value!r}")
    return year, month


def month_range(start: str, end: str) -> list[tuple[int, int]]:
    """Return every (year, month) from `start` to `end` inclusive, both "YYYY-MM"."""
    y, m = parse_month(start)
    end_y, end_m = parse_month(end)
    if (y, m) > (end_y, end_m):
        raise ValueError(f"start {start} is after end {end}")
    out = []
    while (y, m) <= (end_y, end_m):
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out
