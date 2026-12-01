import zipfile
from datetime import datetime

import pytest

from cityflow.context.subway import SUBWAY_COLUMNS, station_zone_map, subway_zone_hour


@pytest.mark.spark
def test_subway_zone_hour_sums(spark):
    ridership = spark.createDataFrame(
        [
            ("2024-01-01T00:00:00.000", "1", "10.0"),
            ("2024-01-01T00:00:00.000", "2", "5.0"),  # same zone as station 1
            ("2024-01-01T01:00:00.000", "1", "7.0"),
            ("2024-01-01T00:00:00.000", "3", "4.0"),
            ("2024-01-01T00:00:00.000", "999", "100.0"),  # no zone: dropped
        ],
        "transit_timestamp string, station_complex_id string, ridership string",
    )
    station_zone = spark.createDataFrame(
        [("1", 161), ("2", 161), ("3", 230)], "station_complex_id string, zone_id int"
    )
    out = subway_zone_hour(spark, ridership, station_zone)
    assert out.columns == SUBWAY_COLUMNS
    assert {(r.zone_id, r.hour_ts): r.entries for r in out.collect()} == {
        (161, datetime(2024, 1, 1, 0)): 15,
        (161, datetime(2024, 1, 1, 1)): 7,
        (230, datetime(2024, 1, 1, 0)): 4,
    }


def _square_zones_zip(tmp_path):
    """Write a zipped shapefile with two 0.01-degree squares (zones 1, 2) in EPSG:2263."""
    import geopandas as gpd
    from shapely.geometry import box

    zones = gpd.GeoDataFrame(
        {"LocationID": [1, 2], "zone": ["West", "East"]},
        geometry=[box(-74.00, 40.70, -73.99, 40.71), box(-73.99, 40.70, -73.98, 40.71)],
        crs="EPSG:4326",
    ).to_crs("EPSG:2263")
    shp_dir = tmp_path / "taxi_zones"
    shp_dir.mkdir()
    zones.to_file(shp_dir / "taxi_zones.shp")
    zip_path = tmp_path / "taxi_zones.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        for f in shp_dir.iterdir():
            zf.write(f, f"taxi_zones/{f.name}")
    return zip_path


def test_station_zone_map_point_in_polygon(tmp_path):
    zones_zip = _square_zones_zip(tmp_path)
    csv = tmp_path / "ridership.csv"
    csv.write_text(
        "transit_timestamp,transit_mode,station_complex_id,station_complex,borough,"
        "latitude,longitude,ridership,transfers\n"
        "2024-01-01T00:00:00.000,subway,A,West St,M,40.705,-73.995,1,0\n"
        "2024-01-01T01:00:00.000,subway,A,West St,M,40.705,-73.995,1,0\n"
        "2024-01-01T00:00:00.000,subway,B,East St,M,40.705,-73.985,1,0\n"
        # Outside both squares, nearest to zone 2.
        "2024-01-01T00:00:00.000,subway,C,Far East,M,40.705,-73.970,1,0\n"
    )
    out = station_zone_map(csv, zones_zip)
    assert list(out.columns) == ["station_complex_id", "zone_id"]
    assert dict(zip(out.station_complex_id, out.zone_id, strict=True)) == {
        "A": 1,
        "B": 2,
        "C": 2,
    }
