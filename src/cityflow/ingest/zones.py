"""TLC taxi zone lookup table and zone shapefile (263 zones plus 264/265 "Unknown")."""

from __future__ import annotations

from pathlib import Path

from cityflow.ingest.common import download_file, make_session

MISC_URL = "https://d37ci6vzurychx.cloudfront.net/misc"

# (url, local file name). The TLC page links the lookup as "taxi+_zone_lookup.csv";
# "taxi_zone_lookup.csv" serves the same file.
ZONE_FILES = [
    (f"{MISC_URL}/taxi_zone_lookup.csv", "taxi_zone_lookup.csv"),
    (f"{MISC_URL}/taxi_zones.zip", "taxi_zones.zip"),
]


def download_zones(raw_dir: Path, *, session=None) -> list[Path]:
    """Download the lookup CSV and shapefile zip to `raw/zones/`."""
    session = session or make_session()
    zone_dir = Path(raw_dir) / "zones"
    return [download_file(url, zone_dir / name, session=session) for url, name in ZONE_FILES]
