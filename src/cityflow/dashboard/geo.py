"""Taxi zone polygons as a small GeoJSON for Plotly maps."""

from __future__ import annotations

import json
from pathlib import Path

from cityflow.context.zones import read_zones

# UTM 18N: a metric CRS for New York, so the simplify tolerance is in metres.
METRIC_CRS = "EPSG:32618"
COORD_DECIMALS = 5  # about 1 m at New York's latitude


def zone_geojson(shp_zip: Path, out: Path, tolerance_m: float = 20) -> dict:
    """Return the taxi zones as simplified EPSG:4326 GeoJSON with feature id = ``zone_id``.

    The result is cached at ``out`` (``data/ref/zones/zones.geojson``). When ``out`` exists,
    it is read back and the shapefile is not needed.
    """
    out = Path(out)
    if out.exists():
        return json.loads(out.read_text())

    import shapely

    zones = read_zones(shp_zip)
    metric = zones.to_crs(METRIC_CRS)
    metric["geometry"] = metric.geometry.simplify(tolerance_m, preserve_topology=True)
    wgs84 = metric.to_crs("EPSG:4326")
    wgs84["geometry"] = shapely.set_precision(wgs84.geometry.values, 10**-COORD_DECIMALS)

    features = [
        {
            "type": "Feature",
            "id": int(row.zone_id),
            "properties": {
                "zone_id": int(row.zone_id),
                "zone": row.zone,
                "borough": row.borough,
            },
            "geometry": shapely.geometry.mapping(row.geometry),
        }
        for row in wgs84.sort_values("zone_id").itertuples()
        if row.geometry is not None and not row.geometry.is_empty
    ]
    gj = {"type": "FeatureCollection", "features": features}
    # mapping() returns tuples; a JSON round trip gives the same lists the cache read returns.
    gj = json.loads(json.dumps(gj))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(gj, separators=(",", ":")))
    return gj
