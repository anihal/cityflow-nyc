from __future__ import annotations

import csv

import pytest

from cityflow.ingest.mta import COLUMNS, dataset_id, download_ridership

from .fakes import FakeResponse, FakeSession


def _row(ts: str, station: str, riders: str) -> dict:
    return {
        "transit_timestamp": ts,
        "transit_mode": "subway",
        "station_complex_id": station,
        "station_complex": f"Station {station}",
        "borough": "Manhattan",
        "latitude": "40.75",
        "longitude": "-73.98",
        "ridership": riders,
        "transfers": "0.0",
    }


def test_dataset_id_by_year():
    assert dataset_id(2024) == "wujg-7c2s"
    assert dataset_id(2025) == "5wq4-mkjj"
    assert dataset_id(2026) == "5wq4-mkjj"
    with pytest.raises(ValueError):
        dataset_id(2019)


def test_mta_pages_until_empty(tmp_path):
    pages = [
        [_row("2024-01-01T00:00:00.000", "1", "80.0"), _row("2024-01-01T00:00:00.000", "2", "5.0")],
        [_row("2024-01-01T01:00:00.000", "1", "12.0"), _row("2024-01-01T01:00:00.000", "2", "1.0")],
        [_row("2024-01-01T02:00:00.000", "1", "3.0")],
        [],
    ]
    session = FakeSession([FakeResponse(p) for p in pages])

    out = download_ridership(2024, 1, tmp_path, session=session, page_size=2)

    assert out == tmp_path / "mta_ridership" / "2024-01.csv"
    assert len(session.calls) == 4
    offsets = [int(kw["params"]["$offset"]) for _, kw in session.calls]
    assert offsets == [0, 2, 4, 5]
    first_url, first_kw = session.calls[0]
    assert first_url == "https://data.ny.gov/resource/wujg-7c2s.json"
    params = first_kw["params"]
    assert params["$limit"] == 2
    assert "transit_timestamp >= '2024-01-01T00:00:00'" in params["$where"]
    assert "transit_timestamp < '2024-02-01T00:00:00'" in params["$where"]
    assert params["$order"]  # stable paging needs an order

    with out.open() as f:
        rows = list(csv.DictReader(f))
    assert list(rows[0].keys()) == COLUMNS
    assert len(rows) == 5
    assert rows[0]["ridership"] == "80.0"
    assert not out.with_suffix(".csv.part").exists()


def test_mta_december_where_crosses_year(tmp_path):
    session = FakeSession(
        [FakeResponse([_row("2025-12-01T00:00:00.000", "1", "1.0")]), FakeResponse([])]
    )
    download_ridership(2025, 12, tmp_path, session=session)
    url, kw = session.calls[0]
    assert url == "https://data.ny.gov/resource/5wq4-mkjj.json"
    assert "transit_timestamp < '2026-01-01T00:00:00'" in kw["params"]["$where"]


def test_mta_skips_existing(tmp_path):
    dest = tmp_path / "mta_ridership" / "2024-01.csv"
    dest.parent.mkdir(parents=True)
    dest.write_text("x\n")
    session = FakeSession([])
    assert download_ridership(2024, 1, tmp_path, session=session) == dest
    assert session.calls == []


def test_mta_no_rows_raises_and_writes_nothing(tmp_path):
    session = FakeSession([FakeResponse([])])
    with pytest.raises(RuntimeError):
        download_ridership(2025, 1, tmp_path, session=session)
    assert not (tmp_path / "mta_ridership" / "2025-01.csv").exists()
