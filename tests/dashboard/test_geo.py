import json
import zipfile

import pytest

gpd = pytest.importorskip("geopandas")
from shapely.geometry import Polygon

from cityflow.dashboard.geo import zone_geojson


def _square(x0: float, y0: float, size: float = 5000.0, steps: int = 50) -> Polygon:
    """A square in EPSG:2263 feet with many collinear points that simplify away."""
    pts = []
    for i in range(steps):
        pts.append((x0 + size * i / steps, y0))
    for i in range(steps):
        pts.append((x0 + size, y0 + size * i / steps))
    for i in range(steps):
        pts.append((x0 + size - size * i / steps, y0 + size))
    for i in range(steps):
        pts.append((x0, y0 + size - size * i / steps))
    return Polygon(pts)


@pytest.fixture
def shp_zip(tmp_path):
    zones = gpd.GeoDataFrame(
        {
            "OBJECTID": [1, 2],
            "LocationID": [43, 161],
            "zone": ["Central Park", "Midtown Center"],
            "borough": ["Manhattan", "Manhattan"],
        },
        geometry=[_square(990000, 220000), _square(995000, 215000)],
        crs="EPSG:2263",
    )
    shp_dir = tmp_path / "shp"
    shp_dir.mkdir()
    zones.to_file(shp_dir / "taxi_zones.shp")
    out = tmp_path / "taxi_zones.zip"
    with zipfile.ZipFile(out, "w") as zf:
        for f in shp_dir.iterdir():
            zf.write(f, f"taxi_zones/{f.name}")
    return out


def test_zone_geojson_ids_and_crs(shp_zip, tmp_path):
    out = tmp_path / "ref" / "zones.geojson"
    gj = zone_geojson(shp_zip, out)

    assert gj["type"] == "FeatureCollection"
    assert sorted(f["id"] for f in gj["features"]) == [43, 161]
    assert all(isinstance(f["id"], int) for f in gj["features"])
    props = {f["id"]: f["properties"] for f in gj["features"]}
    assert props[161]["zone"] == "Midtown Center"
    assert props[161]["borough"] == "Manhattan"
    # EPSG:4326: lon/lat in New York, not State Plane feet.
    lon, lat = gj["features"][0]["geometry"]["coordinates"][0][0]
    assert -74.3 < lon < -73.6
    assert 40.4 < lat < 41.0


def test_zone_geojson_simplifies(shp_zip, tmp_path):
    gj = zone_geojson(shp_zip, tmp_path / "zones.geojson", tolerance_m=20)
    ring = gj["features"][0]["geometry"]["coordinates"][0]
    assert len(ring) < 20  # 200 input points on a square


def test_zone_geojson_writes_and_reuses_cache(shp_zip, tmp_path):
    out = tmp_path / "ref" / "zones.geojson"
    first = zone_geojson(shp_zip, out)
    assert json.loads(out.read_text()) == first

    shp_zip.unlink()  # the cache must not need the shapefile again
    assert zone_geojson(shp_zip, out) == first
