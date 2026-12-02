import json
import os
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from cityflow.streaming.zone_demand_stream import (
    JOB,
    AnomalyFlagger,
    StreamRunTracker,
    late_rows,
    parse_events,
    write_batch,
    zone_windows,
)


def _event(pickup: str, dropoff: str, pu_zone: int = 161, seq: int = 0) -> dict:
    return {
        "event_id": f"green-2024-01-{seq:06d}",
        "service": "green",
        "pickup_ts": pickup,
        "dropoff_ts": dropoff,
        "pu_zone": pu_zone,
        "do_zone": 237,
        "trip_miles": 2.1,
        "fare": 14.2,
        "emitted_at": "2026-12-01T18:30:00.123Z",
    }


def _kafka_df(spark, events: list[dict]):
    """Batch DataFrame shaped like the Kafka source: a binary `value` column."""
    rows = [(json.dumps(e).encode(),) for e in events]
    return spark.createDataFrame(rows, "value binary")


class FakeConn:
    def __init__(self):
        self.entered = 0

    def __enter__(self):
        self.entered += 1
        return self

    def __exit__(self, *exc):
        return False


class Recorder:
    """Fake connect + upsert pair that records every upsert call."""

    def __init__(self):
        self.calls: list[tuple[str, list[dict], list[str]]] = []
        self.dsns: list[str] = []

    def connect(self, dsn):
        self.dsns.append(dsn)
        return FakeConn()

    def upsert(self, conn, table, rows, key_cols):
        self.calls.append((table, [dict(r) for r in rows], list(key_cols)))
        return len(rows)

    def rows(self, table: str) -> list[dict]:
        return [r for t, rows, _ in self.calls if t == table for r in rows]


@pytest.mark.spark
def test_parse_events_roundtrip(spark):
    event = _event("2024-01-01T00:03:11", "2024-01-01T00:15:40")
    row = parse_events(_kafka_df(spark, [event])).collect()[0].asDict()
    assert row["event_id"] == "green-2024-01-000000"
    assert row["service"] == "green"
    assert row["pickup_ts"] == datetime(2024, 1, 1, 0, 3, 11)
    assert row["dropoff_ts"] == datetime(2024, 1, 1, 0, 15, 40)
    assert row["pu_zone"] == 161 and row["do_zone"] == 237
    assert row["trip_miles"] == 2.1 and row["fare"] == 14.2
    assert row["emitted_at"] == datetime(2026, 12, 1, 18, 30, 0, 123000)


@pytest.mark.spark
def test_parse_events_drops_unusable_rows(spark):
    good = _event("2024-01-01T00:03:11", "2024-01-01T00:15:40")
    no_zone = dict(good, pu_zone=None)
    raw = spark.createDataFrame(
        [(json.dumps(good).encode(),), (json.dumps(no_zone).encode(),), (b"not json",)],
        "value binary",
    )
    assert parse_events(raw).count() == 1


@pytest.mark.spark
def test_zone_windows_15min(spark):
    events = [
        _event("2024-01-01T00:01:00", "2024-01-01T00:11:00", seq=1),  # 10 min
        _event("2024-01-01T00:14:00", "2024-01-01T00:34:00", seq=2),  # 20 min
        _event("2024-01-01T00:16:00", "2024-01-01T00:21:00", seq=3),  # 5 min
    ]
    out = zone_windows(parse_events(_kafka_df(spark, events)))
    assert out.columns == ["zone_id", "window_start", "pickups", "avg_duration_min"]
    got = {r["window_start"]: r for r in out.collect()}
    assert set(got) == {datetime(2024, 1, 1, 0, 0), datetime(2024, 1, 1, 0, 15)}
    first, second = got[datetime(2024, 1, 1, 0, 0)], got[datetime(2024, 1, 1, 0, 15)]
    assert (first["zone_id"], first["pickups"], first["avg_duration_min"]) == (161, 2, 15.0)
    assert (second["zone_id"], second["pickups"], second["avg_duration_min"]) == (161, 1, 5.0)


@pytest.mark.spark
def test_zone_windows_groups_by_zone(spark):
    events = [
        _event("2024-01-01T00:01:00", "2024-01-01T00:11:00", pu_zone=161, seq=1),
        _event("2024-01-01T00:02:00", "2024-01-01T00:12:00", pu_zone=161, seq=2),
        _event("2024-01-01T00:03:00", "2024-01-01T00:13:00", pu_zone=237, seq=3),
    ]
    out = zone_windows(parse_events(_kafka_df(spark, events))).collect()
    counts = {(r["zone_id"], r["window_start"]): r["pickups"] for r in out}
    assert counts == {
        (161, datetime(2024, 1, 1, 0, 0)): 2,
        (237, datetime(2024, 1, 1, 0, 0)): 1,
    }


@pytest.mark.spark
def test_write_batch_upserts(spark):
    events = [
        _event("2024-01-01T00:01:00", "2024-01-01T00:11:00", pu_zone=161, seq=1),
        _event("2024-01-01T00:16:00", "2024-01-01T00:26:00", pu_zone=237, seq=2),
    ]
    batch = zone_windows(parse_events(_kafka_df(spark, events)))
    rec = Recorder()
    tracker = StreamRunTracker()
    write_batch(
        batch, 7, "postgresql://fake", tracker=tracker, upsert=rec.upsert, connect=rec.connect
    )

    assert rec.dsns == ["postgresql://fake"]
    tables = [t for t, _, _ in rec.calls]
    assert tables == ["stream_zone_15min", "pipeline_runs"]

    _, rows, keys = rec.calls[0]
    assert keys == ["zone_id", "window_start"]
    assert set(rows[0]) == {"zone_id", "window_start", "pickups", "avg_duration_min", "updated_at"}
    by_key = {(r["zone_id"], r["window_start"]): r for r in rows}
    # Wall-clock window start, stored at UTC offset 0.
    assert set(by_key) == {
        (161, datetime(2024, 1, 1, 0, 0, tzinfo=UTC)),
        (237, datetime(2024, 1, 1, 0, 15, tzinfo=UTC)),
    }
    assert all(r["pickups"] == 1 and r["avg_duration_min"] == 10.0 for r in rows)
    assert all(r["updated_at"].tzinfo is not None for r in rows)

    _, runs, run_keys = rec.calls[1]
    assert run_keys == ["run_id"]
    assert runs[0]["job"] == JOB == "zone_demand_stream"
    assert runs[0]["records_out"] == 2
    assert runs[0]["status"] == "running"


@pytest.mark.spark
def test_write_batch_empty_batch_skips_db(spark):
    empty = zone_windows(parse_events(_kafka_df(spark, [])))
    rec = Recorder()
    write_batch(empty, 0, "postgresql://fake", upsert=rec.upsert, connect=rec.connect)
    assert rec.calls == [] and rec.dsns == []


def test_late_rows_sums_state_operators():
    progress = {"stateOperators": [{"numRowsDroppedByWatermark": 2}, {}]}
    assert late_rows(progress) == 2
    assert late_rows({"stateOperators": []}) == 0
    assert late_rows({}) == 0


def test_tracker_observe_counts_each_progress_once():
    tracker = StreamRunTracker()
    p0 = {
        "batchId": 0,
        "timestamp": "2026-12-01T00:00:00.000Z",
        "numInputRows": 4,
        "stateOperators": [{"numRowsDroppedByWatermark": 0}],
    }
    p1 = {
        "batchId": 1,
        "timestamp": "2026-12-01T00:00:10.000Z",
        "numInputRows": 1,
        "stateOperators": [{"numRowsDroppedByWatermark": 1}],
    }
    assert tracker.observe([p0]) is True
    assert tracker.observe([p0, p1]) is True
    assert tracker.observe([p0, p1]) is False
    assert tracker.stats.records_in == 5
    assert tracker.stats.late_records == 1


# 2024-01-01 is a Monday: hours 00 and 01 are hour_of_week 0 and 1.
_BASELINE = [
    {
        "zone_id": 161,
        "hour_of_week": 0,
        "mean_pickups": 10.0,
        "std_pickups": 2.0,
        "mean_duration": 10.0,
        "std_duration": 100.0,
    },
    {
        "zone_id": 161,
        "hour_of_week": 1,
        "mean_pickups": 10.0,
        "std_pickups": 2.0,
        "mean_duration": 10.0,
        "std_duration": 100.0,
    },
    # Expected below min_expected: never flagged, even with 0 pickups.
    {
        "zone_id": 237,
        "hour_of_week": 0,
        "mean_pickups": 0.5,
        "std_pickups": 0.5,
        "mean_duration": 10.0,
        "std_duration": 100.0,
    },
]


def _flagger(rec: Recorder, **kwargs) -> AnomalyFlagger:
    """Flagger with a fixed baseline. read_windows returns the recorded window rows."""

    def read_windows(conn, start, end):
        final = {}
        for row in rec.rows("stream_zone_15min"):
            if start <= row["window_start"] < end:
                final[(row["zone_id"], row["window_start"])] = row
        return list(final.values())

    return AnomalyFlagger(
        load_baseline=lambda dsn: list(_BASELINE), read_windows=read_windows, **kwargs
    )


def _anomalies(rec: Recorder) -> dict:
    """Last upsert per anomaly key wins, like ON CONFLICT DO UPDATE."""
    return {(r["zone_id"], r["window_start"], r["metric"]): r for r in rec.rows("anomalies")}


def _batch(spark, events):
    return zone_windows(parse_events(_kafka_df(spark, events)))


@pytest.mark.spark
def test_write_batch_flags_spike_at_once(spark):
    # 30 pickups in zone 161 at Monday 00:00 (mean 10, std 2): z = +10 while the window is open.
    events = [
        _event(f"2024-01-01T00:{i % 15:02d}:00", f"2024-01-01T00:{i % 15 + 10:02d}:00", seq=i)
        for i in range(30)
    ]
    rec = Recorder()
    calls = []
    flagger = _flagger(rec)
    flagger._load_baseline = lambda dsn: calls.append(dsn) or list(_BASELINE)
    tracker = StreamRunTracker()
    write_batch(
        _batch(spark, events),
        0,
        "postgresql://fake",
        tracker=tracker,
        flagger=flagger,
        upsert=rec.upsert,
        connect=rec.connect,
    )
    assert [t for t, _, _ in rec.calls] == ["stream_zone_15min", "anomalies", "pipeline_runs"]
    _, rows, keys = rec.calls[1]
    assert keys == ["zone_id", "window_start", "metric"]
    assert rows == [
        {
            "zone_id": 161,
            "window_start": datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
            "metric": "pickups",
            "value": 30.0,
            "expected": 10.0,
            "z_score": 10.0,
        }
    ]
    # The baseline loads once per query, not once per batch.
    write_batch(
        _batch(spark, events[:1]),
        1,
        "postgresql://fake",
        flagger=flagger,
        upsert=rec.upsert,
        connect=rec.connect,
    )
    assert calls == ["postgresql://fake"]


@pytest.mark.spark
def test_drop_flagged_only_after_watermark(spark):
    """A low count is a drop only once the window can no longer grow.

    The flagger uses (max window start of earlier batches) - 30 minutes as the watermark, a
    lower bound of Spark's watermark one batch back. A window is final when its end is at or
    before that watermark.
    """
    rec = Recorder()
    # Tiny windows here; test_final_windows_need_citywide_coverage covers min_coverage.
    flagger = _flagger(rec, min_coverage=0.0)

    def run(batch_id, events):
        write_batch(
            _batch(spark, events),
            batch_id,
            "postgresql://fake",
            flagger=flagger,
            upsert=rec.upsert,
            connect=rec.connect,
        )

    # Batch 0: zone 161 has 1 pickup at 00:01 (z = -4.5), but the 00:00 window is still open.
    # Zone 237 (expected below min_expected) has pickups in the 00:15 and 00:30 windows.
    run(
        0,
        [
            _event("2024-01-01T00:01:00", "2024-01-01T00:11:00", seq=1),
            _event("2024-01-01T00:16:00", "2024-01-01T00:26:00", pu_zone=237, seq=4),
            _event("2024-01-01T00:31:00", "2024-01-01T00:41:00", pu_zone=237, seq=5),
        ],
    )
    assert _anomalies(rec) == {}
    # Batch 1: max window start of earlier batches = 00:30 -> watermark 00:00: nothing final.
    run(1, [_event("2024-01-01T01:00:00", "2024-01-01T01:10:00", seq=2)])
    assert _anomalies(rec) == {}
    # Batch 2: earlier max = 01:00 -> watermark 00:30: windows 00:00 and 00:15 are final.
    run(2, [_event("2024-01-01T01:20:00", "2024-01-01T01:30:00", seq=3)])
    got = _anomalies(rec)
    w0 = datetime(2024, 1, 1, 0, 0, tzinfo=UTC)
    w15 = datetime(2024, 1, 1, 0, 15, tzinfo=UTC)
    assert set(got) == {(161, w0, "pickups"), (161, w15, "pickups")}
    assert (got[(161, w0, "pickups")]["value"], got[(161, w0, "pickups")]["z_score"]) == (1.0, -4.5)
    # Zone 161 had no events at 00:15: the dense grid scores it as 0 pickups.
    w15_row = got[(161, w15, "pickups")]
    assert (w15_row["value"], w15_row["z_score"]) == (0.0, -5.0)

    def empty(batch_id):
        write_batch(
            _batch(spark, []),
            batch_id,
            "postgresql://fake",
            flagger=flagger,
            upsert=rec.upsert,
            connect=rec.connect,
        )

    # An empty batch (like Spark's no-data batch) uses batch 2's 01:15 window:
    # watermark 00:45, so the 00:30 window becomes final.
    empty(3)
    w30 = datetime(2024, 1, 1, 0, 30, tzinfo=UTC)
    assert set(_anomalies(rec)) == set(got) | {(161, w30, "pickups")}
    # The next empty batch makes nothing new final, so it touches no table.
    n_calls = len(rec.calls)
    empty(4)
    assert len(rec.calls) == n_calls


@pytest.mark.spark
def test_final_windows_need_citywide_coverage(spark):
    """A final window with few pickups citywide (a stray old event) gives no drops.

    Citywide expected at Monday 00:00 is 10 + 0.5 = 10.5; min_coverage 0.2 needs 2.1 pickups.
    """
    rec = Recorder()
    flagger = _flagger(rec)

    def run(batch_id, events):
        write_batch(
            _batch(spark, events),
            batch_id,
            "postgresql://fake",
            flagger=flagger,
            upsert=rec.upsert,
            connect=rec.connect,
        )

    # 00:00 window: 1 pickup citywide (zone 237). 00:15 window: 3 pickups citywide.
    run(
        0,
        [_event("2024-01-01T00:01:00", "2024-01-01T00:11:00", pu_zone=237, seq=1)]
        + [
            _event("2024-01-01T00:16:00", "2024-01-01T00:26:00", pu_zone=237, seq=2 + i)
            for i in range(3)
        ],
    )
    run(1, [_event("2024-01-01T01:00:00", "2024-01-01T01:10:00", pu_zone=237, seq=9)])
    run(2, [_event("2024-01-01T01:20:00", "2024-01-01T01:30:00", pu_zone=237, seq=10)])
    w15 = datetime(2024, 1, 1, 0, 15, tzinfo=UTC)
    # Both windows are final, but only 00:15 has coverage: zone 161 (0 pickups) is a drop there.
    assert set(_anomalies(rec)) == {(161, w15, "pickups")}


@pytest.mark.spark
def test_write_batch_without_baseline_skips_anomalies(spark):
    rec = Recorder()
    flagger = AnomalyFlagger(load_baseline=lambda dsn: [], read_windows=lambda *a: [])
    events = [_event("2024-01-01T00:01:00", "2024-01-01T00:11:00", seq=1)]
    write_batch(
        _batch(spark, events),
        0,
        "postgresql://fake",
        flagger=flagger,
        upsert=rec.upsert,
        connect=rec.connect,
    )
    assert [t for t, _, _ in rec.calls] == ["stream_zone_15min"]


def _write_lines(path, events: list[dict], mtime: float) -> None:
    path.write_text("".join(json.dumps(e) + "\n" for e in events))
    os.utime(path, (mtime, mtime))


@pytest.mark.spark
def test_stream_end_to_end_file_source(spark, hadoop_fs, tmp_path):
    """Real streaming query: file source, update mode, foreachBatch -> write_batch.

    Batch 0 moves the watermark to 01:00 - 30 min = 00:30. Spark 3.4+ filters late input
    with the previous batch's watermark, so the 00:30 watermark drops late rows from
    batch 2 on. Batch 2 holds a 00:05 pickup: Spark drops it and the progress metric
    counts it as late.
    """
    src = tmp_path / "in"
    src.mkdir()
    now = time.time()
    _write_lines(
        src / "part-0.json",
        [
            _event("2024-01-01T00:01:00", "2024-01-01T00:11:00", seq=1),
            _event("2024-01-01T00:14:00", "2024-01-01T00:24:00", seq=2),
            _event("2024-01-01T00:16:00", "2024-01-01T00:26:00", seq=3),
            _event("2024-01-01T01:00:00", "2024-01-01T01:10:00", seq=4),
        ],
        now - 20,
    )
    _write_lines(
        src / "part-1.json",
        [_event("2024-01-01T01:05:00", "2024-01-01T01:15:00", seq=5)],
        now - 10,
    )
    _write_lines(
        src / "part-2.json",
        [_event("2024-01-01T00:05:00", "2024-01-01T00:15:00", seq=6)],
        now - 5,
    )

    rec = Recorder()
    tracker = StreamRunTracker()

    def sink(batch_df, batch_id):
        write_batch(
            batch_df,
            batch_id,
            "postgresql://fake",
            tracker=tracker,
            upsert=rec.upsert,
            connect=rec.connect,
        )

    raw = spark.readStream.option("maxFilesPerTrigger", 1).text(str(src))
    query = (
        zone_windows(parse_events(raw))
        .writeStream.outputMode("update")
        .foreachBatch(sink)
        .option("checkpointLocation", str(tmp_path / "chk"))
        .trigger(availableNow=True)
        .queryName(f"zone_demand_test_{uuid.uuid4().hex[:6]}")
        .start()
    )
    query.awaitTermination(120)
    assert not query.isActive
    assert query.exception() is None

    # Last upsert per key wins, like the ON CONFLICT DO UPDATE in PostgreSQL.
    final = {}
    for row in rec.rows("stream_zone_15min"):
        final[(row["zone_id"], row["window_start"])] = row["pickups"]
    assert final == {
        (161, datetime(2024, 1, 1, 0, 0, tzinfo=UTC)): 2,
        (161, datetime(2024, 1, 1, 0, 15, tzinfo=UTC)): 1,
        (161, datetime(2024, 1, 1, 1, 0, tzinfo=UTC)): 2,
    }

    tracker.observe(query.recentProgress)
    assert [p["numInputRows"] for p in query.recentProgress][:3] == [4, 1, 1]
    assert tracker.stats.records_in == 6
    assert tracker.stats.late_records == 1
    assert tracker.stats.records_out == 4
    runs = rec.rows("pipeline_runs")
    assert runs and all(r["run_id"] == tracker.stats.run_id for r in runs)


@pytest.mark.integration
def test_stream_kafka_to_postgres(tmp_path):
    """Replay 1,000 green events into Docker Kafka, run main with availableNow, read Postgres.

    Run inside the spark container (it has the Kafka connector jars):
        docker compose exec spark pytest -m integration tests/streaming/test_zone_demand_stream.py
    """
    import psycopg
    import pyarrow as pa
    import pyarrow.parquet as pq

    from cityflow.config import get_settings

    settings = get_settings()
    # Synthetic green trips on a day no real data uses. Kafka keeps earlier test events, so
    # every run picks its own day; otherwise a rerun would count old copies too.
    start = datetime(2031, 1, 1) + timedelta(days=uuid.uuid4().int % 3650)
    n = 1_000
    pickups = [start + timedelta(seconds=9 * i) for i in range(n)]
    table = pa.table(
        {
            "lpep_pickup_datetime": pickups,
            "lpep_dropoff_datetime": [p + timedelta(minutes=10) for p in pickups],
            "PULocationID": [1 + i % 5 for i in range(n)],
            "DOLocationID": [10] * n,
            "trip_distance": [1.0] * n,
            "fare_amount": [10.0] * n,
        }
    )
    path = tmp_path / f"green_tripdata_{start:%Y-%m}.parquet"
    pq.write_table(table, path)

    day = start.date().isoformat()
    test_window = f"window_start >= '{day}' AND window_start < '{day}'::date + 1"

    def cleanup(since=None):
        # Remove the synthetic rows (and this test's run rows) so the dashboard never shows them.
        with psycopg.connect(settings.postgres_dsn) as conn:
            # All synthetic days: a fresh checkpoint re-reads earlier runs' events from Kafka.
            conn.execute("DELETE FROM stream_zone_15min WHERE window_start >= '2031-01-01'")
            if since is not None:
                conn.execute(
                    "DELETE FROM pipeline_runs WHERE job = %s AND started_at >= %s", (JOB, since)
                )

    cleanup()
    with psycopg.connect(settings.postgres_dsn) as conn:
        test_start = conn.execute("SELECT now()").fetchone()[0]

    try:
        _replay_and_check(path, n, settings, test_window, tmp_path)
    finally:
        cleanup(since=test_start)


def _replay_and_check(path, n, settings, test_window, tmp_path):
    import psycopg
    from kafka import KafkaProducer

    from cityflow.config import TRIPS_TOPIC
    from cityflow.streaming.replay import run_replay
    from cityflow.streaming.zone_demand_stream import main

    producer = KafkaProducer(bootstrap_servers=settings.kafka_bootstrap)
    try:
        assert run_replay(path, "green", float("inf"), None, producer) == n
    finally:
        producer.close()

    rc = main(
        [
            "--bootstrap",
            settings.kafka_bootstrap,
            "--topic",
            TRIPS_TOPIC,
            "--checkpoint",
            str(tmp_path / "chk"),
            "--available-now",
            # The shared topic also holds real replay events; anomaly flags for them do not
            # belong to this test (test_stream_spike_lands_in_anomalies covers the flags).
            "--no-anomalies",
        ]
    )
    assert rc == 0

    with psycopg.connect(settings.postgres_dsn) as conn:
        total = conn.execute(
            f"SELECT coalesce(sum(pickups), 0) FROM stream_zone_15min WHERE {test_window}"
        ).fetchone()[0]
        runs = conn.execute("SELECT count(*) FROM pipeline_runs WHERE job = %s", (JOB,)).fetchone()[
            0
        ]
    assert total == n
    assert runs >= 1


@pytest.mark.integration
def test_stream_spike_lands_in_anomalies(tmp_path):
    """Send a 200-pickup spike to a private Kafka topic, run main, find it in ``anomalies``.

    Plants one ``demand_baseline`` row (zone 6, mean 5, std 2) and restores it afterwards.
    Run inside the spark container, like test_stream_kafka_to_postgres.
    """
    import psycopg
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic

    from cityflow.config import get_settings
    from cityflow.streaming.zone_demand_stream import main

    settings = get_settings()
    zone = 6
    start = datetime(2031, 1, 1, 10) + timedelta(days=uuid.uuid4().int % 3650)
    how = start.weekday() * 24 + start.hour
    topic = f"cityflow.test.anomaly.{uuid.uuid4().hex[:8]}"
    key = (zone, how)

    with psycopg.connect(settings.postgres_dsn) as conn:
        test_start = conn.execute("SELECT now()").fetchone()[0]
        saved = conn.execute(
            "SELECT mean_pickups, std_pickups, mean_duration, std_duration FROM demand_baseline"
            " WHERE zone_id = %s AND hour_of_week = %s",
            key,
        ).fetchone()
        conn.execute(
            "INSERT INTO demand_baseline VALUES (%s, %s, 5, 2, 10, 5) ON CONFLICT (zone_id,"
            " hour_of_week) DO UPDATE SET mean_pickups = 5, std_pickups = 2,"
            " mean_duration = 10, std_duration = 5",
            key,
        )

    admin = KafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap)
    # One partition keeps the send order, so later batches move the watermark forward.
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    try:
        spike = [start + timedelta(seconds=4 * i) for i in range(200)]  # all in one window
        later = [start + timedelta(minutes=m) for m in (60, 90, 120)]
        producer = KafkaProducer(bootstrap_servers=settings.kafka_bootstrap)
        try:
            for i, ts in enumerate(spike + later):
                event = _event(
                    ts.isoformat(), (ts + timedelta(minutes=10)).isoformat(), zone, seq=i
                )
                producer.send(topic, key=str(zone).encode(), value=json.dumps(event).encode())
            producer.flush()
        finally:
            producer.close()

        args = ["--bootstrap", settings.kafka_bootstrap, "--topic", topic]
        args += ["--checkpoint", str(tmp_path / "chk"), "--max-offsets-per-trigger", "100"]
        assert main([*args, "--available-now"]) == 0

        with psycopg.connect(settings.postgres_dsn) as conn:
            row = conn.execute(
                "SELECT value, expected, z_score FROM anomalies"
                " WHERE zone_id = %s AND window_start = %s AND metric = 'pickups'",
                (zone, start.replace(tzinfo=UTC)),
            ).fetchone()
        assert row == (200.0, 5.0, 97.5)
    finally:
        admin.delete_topics([topic])
        admin.close()
        with psycopg.connect(settings.postgres_dsn) as conn:
            for table in ("anomalies", "stream_zone_15min"):
                conn.execute(f"DELETE FROM {table} WHERE window_start >= '2031-01-01'")
            conn.execute(
                "DELETE FROM pipeline_runs WHERE job = %s AND started_at >= %s", (JOB, test_start)
            )
            if saved is None:
                conn.execute(
                    "DELETE FROM demand_baseline WHERE zone_id = %s AND hour_of_week = %s", key
                )
            else:
                conn.execute(
                    "UPDATE demand_baseline SET mean_pickups = %s, std_pickups = %s,"
                    " mean_duration = %s, std_duration = %s"
                    " WHERE zone_id = %s AND hour_of_week = %s",
                    (*saved, *key),
                )
