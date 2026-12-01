import json
from datetime import datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq

from cityflow.config import TRIPS_TOPIC
from cityflow.streaming.replay import replay_schedule, run_replay

T0 = datetime(2024, 1, 1, 0, 0, 0)


class FakeProducer:
    def __init__(self):
        self.sent = []
        self.flushed = False

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))

    def flush(self):
        self.flushed = True


def test_schedule_speedup():
    times = [T0, T0 + timedelta(seconds=60), T0 + timedelta(seconds=120)]
    assert replay_schedule(times, speedup=60) == [0.0, 1.0, 1.0]


def test_schedule_sorts_input():
    times = [T0 + timedelta(seconds=120), T0, T0 + timedelta(seconds=60)]
    assert replay_schedule(times, speedup=60) == [0.0, 1.0, 1.0]


def test_schedule_infinite_speedup():
    times = [T0, T0 + timedelta(hours=1)]
    assert replay_schedule(times, speedup=float("inf")) == [0.0, 0.0]


def test_schedule_empty():
    assert replay_schedule([], speedup=60) == []


def _write_yellow(path, pickups, pu_zones):
    table = pa.table(
        {
            "tpep_pickup_datetime": pa.array(pickups, pa.timestamp("us")),
            "tpep_dropoff_datetime": pa.array(
                [p + timedelta(minutes=10) for p in pickups], pa.timestamp("us")
            ),
            "PULocationID": pa.array(pu_zones, pa.int32()),
            "DOLocationID": pa.array([1] * len(pickups), pa.int32()),
            "trip_distance": pa.array([1.5] * len(pickups)),
            "fare_amount": pa.array([10.0] * len(pickups)),
        }
    )
    pq.write_table(table, path, row_group_size=2)  # several batches


def test_run_replay_sends_all(tmp_path):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    pickups = [T0 + timedelta(minutes=m) for m in (5, 1, 3, 2, 4)]
    _write_yellow(path, pickups, [10, 20, 30, 40, 50])
    producer = FakeProducer()
    sleeps = []

    n = run_replay(
        path, "yellow", speedup=float("inf"), limit=None, producer=producer, sleep=sleeps.append
    )

    assert n == 5
    assert producer.flushed
    assert all(topic == TRIPS_TOPIC for topic, _, _ in producer.sent)
    events = [json.loads(v) for _, _, v in producer.sent]
    assert [e["pickup_ts"][-5:] for e in events] == ["01:00", "02:00", "03:00", "04:00", "05:00"]
    assert [k for _, k, _ in producer.sent] == [b"20", b"40", b"30", b"50", b"10"]
    assert events[0]["event_id"] == "yellow-2024-01-000000"
    assert len({e["event_id"] for e in events}) == 5
    assert all(s == 0.0 for s in sleeps)


def test_run_replay_skips_bad_zones_and_limits(tmp_path):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    pickups = [T0 + timedelta(minutes=m) for m in range(5)]
    _write_yellow(path, pickups, [10, 264, 30, 40, 50])
    producer = FakeProducer()

    n = run_replay(
        path, "yellow", speedup=float("inf"), limit=2, producer=producer, sleep=lambda s: None
    )

    assert n == 2
    assert [k for _, k, _ in producer.sent] == [b"10", b"30"]


def test_run_replay_sleeps_scaled_gaps(tmp_path):
    path = tmp_path / "yellow_tripdata_2024-01.parquet"
    pickups = [T0, T0 + timedelta(seconds=60), T0 + timedelta(seconds=180)]
    _write_yellow(path, pickups, [1, 2, 3])
    sleeps = []

    run_replay(path, "yellow", speedup=60, limit=None, producer=FakeProducer(), sleep=sleeps.append)

    assert sleeps == [1.0, 2.0]  # zero waits are not slept
