from datetime import datetime

import pytest

from cityflow.config import Settings

pytestmark = pytest.mark.spark

ZONE_HOUR_COLUMNS = [
    "zone_id",
    "hour_ts",
    "service",
    "pickups",
    "dropoffs",
    "avg_duration_min",
    "avg_fare",
    "cbd_fee_total",
]

CLEAN_SCHEMA = (
    "service string, pickup_ts timestamp, dropoff_ts timestamp, pu_zone int, do_zone int, "
    "trip_miles double, duration_min double, fare double, tolls double, cbd_fee double, "
    "year int, month int"
)


def _trip(pickup, dropoff, pu, do, fare=10.0, cbd=0.0, service="green"):
    duration = (dropoff - pickup).total_seconds() / 60.0
    return (service, pickup, dropoff, pu, do, 1.0, duration, fare, 0.0, cbd, 2024, 1)


def _by_key(df):
    return {(r.zone_id, r.hour_ts, r.service): r for r in df.collect()}


def test_zone_hour_counts_pickups_and_dropoffs(spark):
    from cityflow.batch.aggregate import zone_hour

    h8 = datetime(2024, 1, 2, 8)
    clean = spark.createDataFrame(
        [
            _trip(datetime(2024, 1, 2, 8, 5), datetime(2024, 1, 2, 8, 25), 1, 2, 10.0, 0.0),
            _trip(datetime(2024, 1, 2, 8, 10), datetime(2024, 1, 2, 8, 40), 1, 2, 20.0, 1.5),
            _trip(datetime(2024, 1, 2, 8, 15), datetime(2024, 1, 2, 8, 25), 2, 1, 30.0, 0.0),
        ],
        CLEAN_SCHEMA,
    )

    out = zone_hour(clean)

    assert out.columns == ZONE_HOUR_COLUMNS
    rows = _by_key(out)
    assert set(rows) == {(1, h8, "green"), (2, h8, "green")}
    z1, z2 = rows[(1, h8, "green")], rows[(2, h8, "green")]
    assert (z1.pickups, z1.dropoffs) == (2, 1)
    assert (z2.pickups, z2.dropoffs) == (1, 2)
    assert z1.avg_duration_min == pytest.approx(25.0)
    assert z1.avg_fare == pytest.approx(15.0)
    assert z1.cbd_fee_total == pytest.approx(1.5)
    assert z2.avg_fare == pytest.approx(30.0)


def test_zone_hour_dropoff_only_zone(spark):
    from cityflow.batch.aggregate import zone_hour

    clean = spark.createDataFrame(
        [_trip(datetime(2024, 1, 2, 8, 5), datetime(2024, 1, 2, 8, 25), 1, 7)], CLEAN_SCHEMA
    )

    rows = _by_key(zone_hour(clean))

    z7 = rows[(7, datetime(2024, 1, 2, 8), "green")]
    assert z7.pickups == 0
    assert z7.dropoffs == 1
    assert z7.avg_duration_min is None
    assert z7.avg_fare is None
    assert z7.cbd_fee_total == 0.0


def test_zone_hour_truncates_to_hour(spark):
    from cityflow.batch.aggregate import zone_hour

    clean = spark.createDataFrame(
        [
            _trip(datetime(2024, 1, 2, 8, 0), datetime(2024, 1, 2, 9, 0), 1, 2),
            _trip(datetime(2024, 1, 2, 8, 59, 59), datetime(2024, 1, 2, 9, 30), 1, 2),
        ],
        CLEAN_SCHEMA,
    )

    rows = _by_key(zone_hour(clean))

    assert rows[(1, datetime(2024, 1, 2, 8), "green")].pickups == 2
    assert rows[(2, datetime(2024, 1, 2, 9), "green")].dropoffs == 2
    assert all(k[1].minute == 0 and k[1].second == 0 for k in rows)


def test_aggregate_month_writes_partition(spark, hadoop_fs, tmp_path):
    from cityflow.batch.aggregate import aggregate_month

    settings = Settings(
        data_dir=tmp_path, lake_uri=str(tmp_path / "lake"), postgres_dsn="", kafka_bootstrap=""
    )
    clean = spark.createDataFrame(
        [
            _trip(datetime(2024, 1, 2, 8, 5), datetime(2024, 1, 2, 8, 25), 1, 2),
            _trip(datetime(2024, 1, 2, 9, 5), datetime(2024, 1, 2, 9, 25), 1, 2),
            # Dropoff after the month ends: its dropoff row belongs to February.
            _trip(datetime(2024, 1, 31, 23, 50), datetime(2024, 2, 1, 0, 10), 3, 4),
            _trip(datetime(2024, 1, 2, 8, 5), datetime(2024, 1, 2, 8, 25), 1, 2, service="yellow"),
        ],
        CLEAN_SCHEMA,
    )
    clean.write.partitionBy("service", "year", "month").parquet(settings.lake("clean", "trips"))

    stats = aggregate_month(spark, "green", 2024, 1, settings)

    assert stats.status == "success"
    assert stats.job == "aggregate"
    assert stats.records_in == 3
    assert stats.records_out == 5  # (1,8h) (2,8h) (1,9h) (2,9h) (3,23h)
    agg = spark.read.parquet(settings.lake("agg", "zone_hour"))
    assert set(agg.columns) == {*ZONE_HOUR_COLUMNS, "year", "month"}
    assert agg.count() == 5
    assert {(r.service, r.year, r.month) for r in agg.collect()} == {("green", 2024, 1)}

    # Spark ignores input roots whose name starts with "_", so read the run folder itself.
    assert [p.name for p in (tmp_path / "lake" / "_runs").iterdir()] == [stats.run_id]
    run = spark.read.json(settings.lake("_runs", stats.run_id)).collect()[0]
    assert (run.status, run.records_in, run.records_out) == ("success", 3, 5)

    # A rerun overwrites only its own partition and does not duplicate rows.
    aggregate_month(spark, "green", 2024, 1, settings)
    assert spark.read.parquet(settings.lake("agg", "zone_hour")).count() == 5
