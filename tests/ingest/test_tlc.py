from __future__ import annotations

import pytest

from cityflow.ingest.tlc import download_tlc, tlc_url
from cityflow.ingest.zones import ZONE_FILES, download_zones

from .fakes import FakeResponse, FakeSession


def test_tlc_url_yellow():
    assert (
        tlc_url("yellow", 2024, 1)
        == "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
    )


def test_tlc_url_fhvhv_pads_month():
    assert tlc_url("fhvhv", 2025, 6).endswith("/trip-data/fhvhv_tripdata_2025-06.parquet")


def test_tlc_url_rejects_unknown_service():
    with pytest.raises(ValueError):
        tlc_url("limo", 2024, 1)


def test_tlc_url_rejects_bad_month():
    with pytest.raises(ValueError):
        tlc_url("yellow", 2024, 13)


def test_download_tlc_path(tmp_path):
    session = FakeSession([FakeResponse(b"PAR1")])
    out = download_tlc("green", 2024, 1, tmp_path, session=session)
    assert out == tmp_path / "tlc" / "green" / "green_tripdata_2024-01.parquet"
    assert out.read_bytes() == b"PAR1"
    assert session.calls[0][0] == tlc_url("green", 2024, 1)


def test_download_zones_paths(tmp_path):
    session = FakeSession([FakeResponse(b"LocationID,Borough\n"), FakeResponse(b"PK")])
    out = download_zones(tmp_path, session=session)
    assert out == [
        tmp_path / "zones" / "taxi_zone_lookup.csv",
        tmp_path / "zones" / "taxi_zones.zip",
    ]
    assert [c[0] for c in session.calls] == [url for url, _ in ZONE_FILES]


@pytest.mark.network
def test_tlc_green_head_is_reachable():
    import requests

    resp = requests.head(tlc_url("green", 2024, 1), timeout=30)
    assert resp.status_code == 200
