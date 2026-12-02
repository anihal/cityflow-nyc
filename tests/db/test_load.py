import json
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cityflow.db.load import DATASETS, load_dataset


class FakeCursor:
    def __init__(self, calls):
        self.calls = calls

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def executemany(self, query, rows):
        self.calls.append((query, list(rows)))


class FakeConn:
    """Record every executemany call that upsert_rows makes."""

    def __init__(self):
        self.calls = []

    def cursor(self):
        return FakeCursor(self.calls)


def _write_zone_hour(data_dir, n):
    part = data_dir / "agg" / "zone_hour" / "service=green" / "year=2024" / "month=1"
    part.mkdir(parents=True)
    table = pa.table(
        {
            "zone_id": pa.array(range(1, n + 1), pa.int32()),
            "hour_ts": pa.array([datetime(2024, 1, 2, 8)] * n, pa.timestamp("us")),
            "pickups": pa.array([3] * n, pa.int32()),
            "dropoffs": pa.array([1] * n, pa.int32()),
            "avg_duration_min": pa.array([12.5] * n),
            "avg_fare": pa.array([None] * n, pa.float64()),
            "cbd_fee_total": pa.array([0.0] * n),
        }
    )
    pq.write_table(table, part / "part-00000.parquet")
    (part.parent.parent.parent / "_SUCCESS").write_text("")


def test_load_dataset_batches(tmp_path):
    _write_zone_hour(tmp_path, 5)
    conn = FakeConn()

    written = load_dataset(conn, "zone_hour", tmp_path, batch_size=2)

    assert written == 5
    assert [len(rows) for _, rows in conn.calls] == [2, 2, 1]
    row = conn.calls[0][1][0]
    assert set(row) == set(DATASETS["zone_hour"].columns)
    assert row["service"] == "green"
    assert row["hour_ts"] == datetime(2024, 1, 2, 8, tzinfo=UTC)
    assert row["avg_fare"] is None
    assert "year" not in row


def test_load_parquet_skips_other_files(tmp_path):
    # The dashboard caches zones.geojson next to ref/zones/zones.parquet.
    _write_zone_hour(tmp_path, 3)
    part = tmp_path / "agg" / "zone_hour" / "service=green"
    (part / "cache.geojson").write_text("{}")
    (part / "year=2024" / "month=1" / ".part-00000.parquet.crc").write_bytes(b"x")
    conn = FakeConn()

    written = load_dataset(conn, "zone_hour", tmp_path, batch_size=10)

    assert written == 3
    assert conn.calls[0][1][0]["service"] == "green"


def test_load_unknown_dataset_raises(tmp_path):
    with pytest.raises(KeyError, match="no_such"):
        load_dataset(FakeConn(), "no_such", tmp_path)


def test_load_runs_reads_json(tmp_path):
    run_dir = tmp_path / "_runs" / "aggregate-20261201T183000Z-abc123"
    run_dir.mkdir(parents=True)
    row = {
        "job": "aggregate",
        "run_id": "aggregate-20261201T183000Z-abc123",
        "started_at": "2026-12-01T18:30:00.123456+00:00",
        "records_in": 3,
        "records_out": 2,
        "records_dropped": 0,
        "late_records": 0,
        "status": "failed",
    }  # Spark leaves out null fields, so finished_at is missing.
    (run_dir / "part-00000.json").write_text(json.dumps(row) + "\n")
    (run_dir / "_SUCCESS").write_text("")
    conn = FakeConn()

    assert load_dataset(conn, "runs", tmp_path) == 1

    got = conn.calls[0][1][0]
    assert got["run_id"] == row["run_id"]
    assert got["started_at"] == datetime(2026, 12, 1, 18, 30, 0, 123456, tzinfo=UTC)
    assert got["finished_at"] is None
    assert got["status"] == "failed"


def test_load_missing_path_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_dataset(FakeConn(), "zone_hour", tmp_path)


def test_load_forecast_metrics_drops_extra_columns(tmp_path):
    out = tmp_path / "agg" / "forecast_metrics"
    out.mkdir(parents=True)
    table = pa.table(
        {
            "model": ["gbt", "baseline_last_week"],
            "horizon_h": pa.array([1, 1], pa.int32()),
            "eval_start": pa.array([datetime(2025, 4, 1)] * 2, pa.timestamp("us", tz="UTC")),
            "eval_end": pa.array([datetime(2025, 7, 1)] * 2, pa.timestamp("us", tz="UTC")),
            "mae": [3.0, 5.0],
            "mape": [0.2, 0.4],
            "n": [10, 10],
        }
    )
    pq.write_table(table, out / "part-00000.parquet")
    conn = FakeConn()

    assert load_dataset(conn, "forecast_metrics", tmp_path) == 2
    row = conn.calls[0][1][0]
    assert set(row) == {"model", "horizon_h", "eval_start", "mae", "mape"}
    assert row["eval_start"] == datetime(2025, 4, 1, tzinfo=UTC)
    assert DATASETS["forecasts"].key_cols == ("zone_id", "target_hour", "horizon_h", "model")
    assert DATASETS["forecasts"].time_cols == ("target_hour",)
