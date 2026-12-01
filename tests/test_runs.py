from datetime import UTC, datetime

import pytest

from cityflow.runs import RunStats, new_run_id, write_run


def test_new_run_id_format():
    rid = new_run_id("clean_trips", datetime(2026, 12, 1, 18, 30, tzinfo=UTC))
    assert rid.startswith("clean_trips-20261201T183000Z-")
    assert len(rid.rsplit("-", 1)[1]) == 6


def test_finish_sets_status_and_time():
    s = RunStats(job="aggregate", records_in=10, records_out=8, records_dropped=2).finish()
    assert s.status == "success"
    assert s.finished_at is not None
    assert set(s.as_row()) == {
        "job",
        "run_id",
        "started_at",
        "finished_at",
        "records_in",
        "records_out",
        "records_dropped",
        "late_records",
        "status",
    }


@pytest.mark.spark
def test_write_run_roundtrip(spark, hadoop_fs, tmp_path):
    s = RunStats(job="aggregate", records_in=3).finish()
    path = write_run(spark, str(tmp_path / "_runs"), s)
    row = spark.read.json(path).collect()[0]
    assert row.run_id == s.run_id and row.records_in == 3 and row.status == "success"
