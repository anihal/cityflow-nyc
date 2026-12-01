"""Taxi zone reference table with the congestion pricing flag ``in_cbd``. Runs locally.

The Manhattan Congestion Relief Zone (the "CBD") is Manhattan south of and including 60th St,
without the FDR Drive, the West Side Highway and the Battery Park underpass.

Geometry source: MTA "Central Business District Geofence: Beginning June 2024" on data.ny.gov,
dataset ``srxy-5nxn`` (7 polygons, EPSG:4326). A taxi zone is in the CBD when more than 50%
of its area lies inside the geofence. This gives 37 zones.

The MTA also publishes its own list, "MTA Central Business District Taxi Zones" (``yfdc-w5jh``,
38 zones). It adds zone 12 (Battery Park): only 9% of that zone lies inside the geofence,
because the park and the underpass are outside the toll zone.

Fallback without the geofence: Manhattan zones whose centroid lies south of a line along
60th St, without the islands (zones 103-105, 202). This gives the same 38 zones as ``yfdc-w5jh``.

``build_zone_ref`` uses the MTA list (``MTA_CBD_TAXI_ZONES``) for ``in_cbd``, so the congestion
pricing study uses the official definition. ``cbd_zone_ids`` stays as a geometric cross-check.
"""

from __future__ import annotations

import zipfile
from pathlib import Path
from typing import TYPE_CHECKING

from cityflow.ingest.common import download_file, make_session

if TYPE_CHECKING:
    import geopandas as gpd

CBD_GEOFENCE_DATASET = "srxy-5nxn"
CBD_GEOFENCE_URL = (
    f"https://data.ny.gov/api/geospatial/{CBD_GEOFENCE_DATASET}?method=export&format=GeoJSON"
)
CBD_GEOFENCE_FILE = "cbd_geofence.geojson"
CBD_MIN_AREA_SHARE = 0.5

# MTA "Central Business District Taxi Zones" (data.ny.gov ``yfdc-w5jh``): the official list.
MTA_CBD_TAXI_ZONES_DATASET = "yfdc-w5jh"
MTA_CBD_TAXI_ZONES = frozenset(
    {
        4,
        12,
        13,
        45,
        48,
        50,
        68,
        79,
        87,
        88,
        90,
        100,
        107,
        113,
        114,
        125,
        137,
        144,
        148,
        158,
        161,
        162,
        163,
        164,
        170,
        186,
        209,
        211,
        224,
        229,
        230,
        231,
        232,
        233,
        234,
        246,
        249,
        261,
    }
)

# 60th St from the Hudson (12th Ave) to the East River (FDR Drive), lon/lat.
SIXTIETH_ST_WEST = (-73.9937, 40.7724)
SIXTIETH_ST_EAST = (-73.9586, 40.7592)
ISLAND_ZONES = {103, 104, 105, 202}  # Governors/Ellis/Liberty Islands, Roosevelt Island
UNKNOWN_ZONES = {264, 265}
ZONE_REF_COLUMNS = ["zone_id", "borough", "zone", "service_zone", "in_cbd"]


def download_cbd_geofence(raw_dir: Path, *, session=None) -> Path:
    """Download the MTA CBD geofence GeoJSON to `raw/zones/cbd_geofence.geojson`."""
    dest = Path(raw_dir) / "zones" / CBD_GEOFENCE_FILE
    return download_file(CBD_GEOFENCE_URL, dest, session=session or make_session())


def read_zones(zones_shp_zip: Path) -> gpd.GeoDataFrame:
    """Read the TLC taxi zone shapefile from its zip. Adds an int column ``zone_id``."""
    import geopandas as gpd

    with zipfile.ZipFile(zones_shp_zip) as zf:
        shp = next(n for n in zf.namelist() if n.lower().endswith(".shp"))
    zones = gpd.read_file(f"zip://{Path(zones_shp_zip).resolve()}!{shp}")
    zones["zone_id"] = zones["LocationID"].astype("int32")
    return zones


def _centroid_south_of_60th(zones: gpd.GeoDataFrame) -> set[int]:
    (x1, y1), (x2, y2) = SIXTIETH_ST_WEST, SIXTIETH_ST_EAST
    manhattan = zones[(zones["borough"] == "Manhattan") & ~zones["zone_id"].isin(ISLAND_ZONES)]
    centroids = manhattan.geometry.centroid.to_crs("EPSG:4326")
    # Sign of the cross product: negative means the point is south of the west-to-east line.
    side = (x2 - x1) * (centroids.y - y1) - (y2 - y1) * (centroids.x - x1)
    return {int(z) for z in manhattan.loc[side < 0, "zone_id"]}


def cbd_zone_ids(zones_shp_zip: Path, cbd_geojson: Path | None = None) -> set[int]:
    """Return the taxi zone IDs inside the Manhattan Congestion Relief Zone.

    With `cbd_geojson`: zones with more than 50% of their area inside the geofence.
    Without it: Manhattan zones whose centroid lies south of 60th St.
    """
    import geopandas as gpd

    zones = read_zones(zones_shp_zip)
    if cbd_geojson is None:
        return _centroid_south_of_60th(zones)
    cbd = gpd.read_file(cbd_geojson).to_crs(zones.crs).union_all()
    share = zones.geometry.intersection(cbd).area / zones.geometry.area
    return {int(z) for z in zones.loc[share > CBD_MIN_AREA_SHARE, "zone_id"]}


def build_zone_ref(
    lookup_csv: Path,
    zones_shp_zip: Path,
    out: Path,
    *,
    cbd_geojson: Path | None = None,
    cbd_ids: set[int] | frozenset[int] | None = MTA_CBD_TAXI_ZONES,
) -> Path:
    """Write the zone reference (``ref/zones``) as `out`/zones.parquet and return that file.

    Columns: zone_id, borough, zone, service_zone, in_cbd. Zone IDs 264/265 are dropped.
    ``in_cbd`` comes from `cbd_ids` (default: the official MTA list). Pass ``cbd_ids=None``
    to compute it from geometry with ``cbd_zone_ids``.
    """
    import pandas as pd

    lookup = pd.read_csv(lookup_csv)
    ref = pd.DataFrame(
        {
            "zone_id": lookup["LocationID"].astype("int32"),
            "borough": lookup["Borough"],
            "zone": lookup["Zone"],
            "service_zone": lookup["service_zone"],
        }
    )
    ref = ref[~ref["zone_id"].isin(UNKNOWN_ZONES)].sort_values("zone_id")
    if cbd_ids is None:
        cbd_ids = cbd_zone_ids(zones_shp_zip, cbd_geojson)
    ref["in_cbd"] = ref["zone_id"].isin(cbd_ids)
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    path = out / "zones.parquet"
    ref[ZONE_REF_COLUMNS].to_parquet(path, index=False)
    return path
