import pandas as pd
import pytest

from cityflow.context.zones import (
    MTA_CBD_TAXI_ZONES,
    build_zone_ref,
    cbd_zone_ids,
    download_cbd_geofence,
)
from cityflow.ingest.zones import download_zones


@pytest.fixture(scope="module")
def zone_files(tmp_path_factory):
    raw = tmp_path_factory.mktemp("raw")
    lookup, shp_zip = download_zones(raw)
    return lookup, shp_zip, download_cbd_geofence(raw)


@pytest.mark.network
def test_cbd_zones_include_times_sq_and_exclude_harlem(zone_files):
    _, shp_zip, geofence = zone_files
    ids = cbd_zone_ids(shp_zip, geofence)
    assert 230 in ids  # Times Sq/Theatre District
    assert 74 not in ids  # East Harlem North
    assert {161, 87, 231}.issubset(ids)  # Midtown Center, FiDi North, TriBeCa/Civic Center
    assert not ids & {142, 143, 236, 237, 238, 239}  # Lincoln Sq, UES, UWS: above 60th St


@pytest.mark.network
def test_cbd_zones_centroid_fallback(zone_files):
    _, shp_zip, geofence = zone_files
    fallback = cbd_zone_ids(shp_zip)
    assert 230 in fallback and 74 not in fallback
    assert not fallback & {103, 104, 105, 202}  # islands
    # The two rules differ by at most a few edge zones (Battery Park).
    assert len(fallback ^ cbd_zone_ids(shp_zip, geofence)) <= 2


@pytest.mark.network
def test_build_zone_ref_drops_unknown_zones(zone_files, tmp_path):
    lookup, shp_zip, geofence = zone_files
    path = build_zone_ref(lookup, shp_zip, tmp_path / "zones", cbd_geojson=geofence)
    df = pd.read_parquet(path)
    assert list(df.columns) == ["zone_id", "borough", "zone", "service_zone", "in_cbd"]
    assert len(df) == 263
    assert df.zone_id.max() == 263
    assert df.set_index("zone_id").loc[230, "in_cbd"]
    # The official MTA list decides in_cbd: Battery Park (12) is in, 38 zones in total.
    assert df.set_index("zone_id").loc[12, "in_cbd"]
    assert df.in_cbd.sum() == 38


def test_mta_cbd_list_has_38_manhattan_zones():
    assert len(MTA_CBD_TAXI_ZONES) == 38
    assert 230 in MTA_CBD_TAXI_ZONES and 74 not in MTA_CBD_TAXI_ZONES


@pytest.mark.network
def test_mta_cbd_list_matches_geofence(zone_files):
    _, shp_zip, geofence = zone_files
    # The geofence area rule misses only Battery Park (12), which is mostly parkland.
    assert MTA_CBD_TAXI_ZONES - cbd_zone_ids(shp_zip, geofence) == {12}
    assert cbd_zone_ids(shp_zip, geofence) <= MTA_CBD_TAXI_ZONES
