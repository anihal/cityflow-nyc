"""Build the local reference tables: zones (with ``in_cbd``), station -> zone map, holidays.

Run: python -m cityflow.context.build_ref [--data-dir data] [--years 2024,2025]

Reads ``<data-dir>/raw/zones/``, ``<data-dir>/raw/mta_ridership/*.csv`` and writes
``<data-dir>/ref/{zones,station_zone,holidays}/``. Downloads missing zone files and the MTA CBD
geofence. The run row goes to ``<data-dir>/_runs/<run_id>/part-00000.json``.
Stage ``ref/station_zone`` to the lake before ``join_context`` runs on Dataproc.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import requests

from cityflow.config import get_settings
from cityflow.context.holidays import holiday_table
from cityflow.context.subway import station_zone_map
from cityflow.context.zones import CBD_GEOFENCE_FILE, build_zone_ref, download_cbd_geofence
from cityflow.ingest.zones import download_zones
from cityflow.runs import RunStats

log = logging.getLogger(__name__)
JOB = "build_ref"


def write_local_run(runs_dir: Path, stats: RunStats) -> Path:
    """Write `stats` as one JSON line to `runs_dir`/<run_id>/part-00000.json (Spark layout)."""
    row = stats.as_row()
    for key in ("started_at", "finished_at"):
        row[key] = row[key].isoformat() if row[key] else None
    path = Path(runs_dir) / stats.run_id / "part-00000.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(row) + "\n")
    return path


def _geofence(raw_dir: Path, download: bool) -> Path | None:
    path = raw_dir / "zones" / CBD_GEOFENCE_FILE
    if download and not path.exists():
        try:
            download_cbd_geofence(raw_dir)
        except requests.RequestException as exc:
            log.warning("CBD geofence download failed (%s); use the 60th St centroid rule", exc)
    return path if path.exists() else None


def build_ref(data_dir: Path, years: list[int], *, download: bool = True) -> dict:
    """Write the three reference tables under `data_dir`/ref and return a summary dict."""
    data_dir = Path(data_dir)
    raw_dir, ref_dir = data_dir / "raw", data_dir / "ref"
    stats = RunStats(job=JOB)
    try:
        if download:
            download_zones(raw_dir)
        lookup = raw_dir / "zones" / "taxi_zone_lookup.csv"
        shp_zip = raw_dir / "zones" / "taxi_zones.zip"
        geofence = _geofence(raw_dir, download)

        zones_path = build_zone_ref(lookup, shp_zip, ref_dir / "zones", cbd_geojson=geofence)
        import pandas as pd

        zones = pd.read_parquet(zones_path)
        lookup_rows = len(pd.read_csv(lookup))

        csvs = sorted((raw_dir / "mta_ridership").glob("*.csv"))
        if not csvs:
            raise FileNotFoundError(f"no MTA ridership CSV in {raw_dir / 'mta_ridership'}")
        station_zone = station_zone_map(csvs, shp_zip)
        (ref_dir / "station_zone").mkdir(parents=True, exist_ok=True)
        station_zone.to_parquet(ref_dir / "station_zone" / "station_zone.parquet", index=False)

        holidays = holiday_table(years)
        (ref_dir / "holidays").mkdir(parents=True, exist_ok=True)
        holidays.to_parquet(ref_dir / "holidays" / "holidays.parquet", index=False)

        stats.records_in = lookup_rows + len(station_zone)
        stats.records_out = len(zones) + len(station_zone)
        stats.records_dropped = stats.records_in - stats.records_out
        stats.finish("success")
    except BaseException:
        stats.finish("failed")
        write_local_run(data_dir / "_runs", stats)
        raise
    write_local_run(data_dir / "_runs", stats)
    cbd = sorted(int(z) for z in zones.loc[zones["in_cbd"], "zone_id"])
    return {
        "run_id": stats.run_id,
        "cbd_source": "geofence" if geofence else "centroid",
        "zones": len(zones),
        "cbd_zones": cbd,
        "stations": len(station_zone),
        "station_zones": int(station_zone["zone_id"].nunique()),
        "holidays": len(holidays),
    }


def main(argv: list[str] | None = None) -> dict:
    parser = argparse.ArgumentParser(description="Build zone, station and holiday tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="default: CITYFLOW_DATA_DIR")
    parser.add_argument("--years", default="2024,2025", help="holiday years, comma separated")
    parser.add_argument("--no-download", action="store_true", help="use local files only")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    data_dir = args.data_dir or get_settings().data_dir
    years = [int(y) for y in args.years.split(",") if y.strip()]
    summary = build_ref(data_dir, years, download=not args.no_download)
    print(json.dumps(summary))
    return summary


if __name__ == "__main__":
    main()
