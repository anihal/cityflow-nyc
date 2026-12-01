from __future__ import annotations

import pytest
import requests

from cityflow.ingest.common import download_file, month_range

from .fakes import FakeResponse, FakeSession


def test_month_range_crosses_year():
    assert month_range("2024-11", "2025-02") == [(2024, 11), (2024, 12), (2025, 1), (2025, 2)]


def test_month_range_single_month():
    assert month_range("2024-01", "2024-01") == [(2024, 1)]


def test_month_range_rejects_reversed():
    with pytest.raises(ValueError):
        month_range("2025-02", "2024-11")


def test_download_skips_existing(tmp_path):
    dest = tmp_path / "a" / "file.parquet"
    dest.parent.mkdir()
    dest.write_bytes(b"old")
    session = FakeSession([])  # any request raises

    assert download_file("https://example.test/file.parquet", dest, session=session) == dest
    assert session.calls == []
    assert dest.read_bytes() == b"old"


def test_download_writes_part_then_renames(tmp_path, monkeypatch):
    dest = tmp_path / "sub" / "file.parquet"
    part = dest.with_suffix(dest.suffix + ".part")
    seen = {}

    from cityflow.ingest import common

    real_replace = common.os.replace

    def spy_replace(src, dst):
        seen["src"], seen["dst"] = str(src), str(dst)
        seen["part_content"] = part.read_bytes()
        seen["dest_existed"] = dest.exists()
        return real_replace(src, dst)

    monkeypatch.setattr(common.os, "replace", spy_replace)
    session = FakeSession([FakeResponse(b"x" * 3000)])

    out = download_file("https://example.test/file.parquet", dest, session=session)

    assert out == dest
    assert seen == {
        "src": str(part),
        "dst": str(dest),
        "part_content": b"x" * 3000,
        "dest_existed": False,
    }
    assert dest.read_bytes() == b"x" * 3000
    assert not part.exists()
    assert session.calls[0][1].get("stream") is True


def test_download_http_error_leaves_no_file(tmp_path):
    dest = tmp_path / "file.parquet"
    session = FakeSession([FakeResponse(b"denied", status_code=403)])

    with pytest.raises(requests.HTTPError):
        download_file("https://example.test/file.parquet", dest, session=session)

    assert not dest.exists()
    assert not dest.with_suffix(".parquet.part").exists()
