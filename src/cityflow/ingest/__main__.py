"""CLI: python -m cityflow.ingest --sources tlc,zones,mta,weather --services yellow,green,fhvhv
--start 2024-01 --end 2025-06

Downloads land under ``get_settings().raw_dir`` (``$CITYFLOW_DATA_DIR/raw``). Existing files
are skipped. One failed file does not stop the others; the exit code is 1 when any failed.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import requests

from cityflow.config import TLC_SERVICES, get_settings
from cityflow.ingest.common import make_session, month_range
from cityflow.ingest.mta import download_ridership
from cityflow.ingest.tlc import download_tlc
from cityflow.ingest.weather import download_weather
from cityflow.ingest.zones import download_zones

SOURCES = ("tlc", "zones", "mta", "weather")
log = logging.getLogger("cityflow.ingest")


def _csv(value: str) -> list[str]:
    return [v.strip() for v in value.split(",") if v.strip()]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m cityflow.ingest", description=__doc__)
    p.add_argument("--sources", type=_csv, default=list(SOURCES), help="comma list")
    p.add_argument("--services", type=_csv, default=["yellow", "green", "fhvhv"])
    p.add_argument("--start", required=True, help="first month, YYYY-MM")
    p.add_argument("--end", required=True, help="last month, YYYY-MM")
    p.add_argument("--raw-dir", type=Path, default=None, help="override settings raw_dir")
    args = p.parse_args(argv)
    if bad := sorted(set(args.sources) - set(SOURCES)):
        p.error(f"unknown sources {bad}; choose from {list(SOURCES)}")
    if bad := sorted(set(args.services) - set(TLC_SERVICES)):
        p.error(f"unknown services {bad}; choose from {sorted(TLC_SERVICES)}")
    return args


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)
    raw_dir = args.raw_dir or get_settings().raw_dir
    months = month_range(args.start, args.end)
    session = make_session()

    jobs = []
    if "zones" in args.sources:
        jobs.append(("zones", lambda: download_zones(raw_dir, session=session)))
    for year, month in months:
        if "tlc" in args.sources:
            for service in args.services:
                jobs.append(
                    (
                        f"tlc {service} {year}-{month:02d}",
                        lambda s=service, y=year, m=month: download_tlc(
                            s, y, m, raw_dir, session=session
                        ),
                    )
                )
        if "mta" in args.sources:
            jobs.append(
                (
                    f"mta {year}-{month:02d}",
                    lambda y=year, m=month: download_ridership(y, m, raw_dir, session=session),
                )
            )
    if "weather" in args.sources:
        for year in sorted({y for y, _ in months}):
            jobs.append(
                (
                    f"weather {year}",
                    lambda y=year: download_weather(y, raw_dir, session=session),
                )
            )

    failed = []
    for name, job in jobs:
        try:
            result = job()
            paths = result if isinstance(result, list) else [result]
            for path in paths:
                log.info("ok %s: %s (%d bytes)", name, path, path.stat().st_size)
        except (requests.RequestException, OSError, RuntimeError, ValueError) as exc:
            log.error("failed %s: %s", name, exc)
            failed.append(name)
    log.info("done: %d ok, %d failed", len(jobs) - len(failed), len(failed))
    if failed:
        log.error("failed jobs: %s", ", ".join(failed))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
