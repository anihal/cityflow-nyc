from datetime import datetime

import pytest

from cityflow.config import Settings

pytestmark = pytest.mark.spark

CLEAN_COLUMNS = [
    "service",
    "pickup_ts",
    "dropoff_ts",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_min",
    "fare",
    "tolls",
    "cbd_fee",
    "year",
    "month",
]


def _yellow_row(pickup, dropoff, pu=161, do=237, miles=2.0, fare=12.5, **extra):
    row = {
        "VendorID": 1,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": dropoff,
        "passenger_count": 1.0,
        "trip_distance": miles,
        "PULocationID": pu,
        "DOLocationID": do,
        "fare_amount": fare,
        "tolls_amount": 0.0,
    }
    row.update(extra)
    return row


def _yellow_df(spark, rows):
    schema = (
        "VendorID int, tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, "
        "passenger_count double, trip_distance double, PULocationID int, DOLocationID int, "
        "fare_amount double, tolls_amount double"
    )
    return spark.createDataFrame(
        [tuple(r[c.split()[0]] for c in schema.split(", ")) for r in rows], schema
    )


def _clean_df(spark, rows):
    schema = (
        "service string, pickup_ts timestamp, dropoff_ts timestamp, pu_zone int, do_zone int, "
        "trip_miles double, duration_min double, fare double, tolls double, cbd_fee double, "
        "year int, month int"
    )
    return spark.createDataFrame(rows, schema)


def test_normalize_yellow_columns(spark):
    from cityflow.batch.clean_trips import normalize

    raw = _yellow_df(
        spark, [_yellow_row(datetime(2024, 1, 1, 0, 3), datetime(2024, 1, 1, 0, 15), miles=2.1)]
    )
    out = normalize(raw, "yellow")

    assert out.columns == CLEAN_COLUMNS
    row = out.collect()[0]
    assert row.service == "yellow"
    assert row.pu_zone == 161 and row.do_zone == 237
    assert row.trip_miles == pytest.approx(2.1)
    assert row.duration_min == pytest.approx(12.0)
    assert row.fare == pytest.approx(12.5)
    assert (row.year, row.month) == (2024, 1)
    assert dict(out.dtypes)["pu_zone"] == "int"


def test_normalize_fhv_nulls_fare(spark):
    from cityflow.batch.clean_trips import apply_rules, normalize

    raw = spark.createDataFrame(
        [
            (
                "B00001",
                datetime(2024, 1, 5, 8, 0),
                datetime(2024, 1, 5, 8, 30),
                10.0,
                20.0,
                None,
                "B00001",
            )
        ],
        "dispatching_base_num string, pickup_datetime timestamp, dropOff_datetime timestamp, "
        "PUlocationID double, DOlocationID double, SR_Flag int, Affiliated_base_number string",
    )
    out = normalize(raw, "fhv")

    row = out.collect()[0]
    assert row.fare is None and row.trip_miles is None and row.tolls is None
    assert row.cbd_fee == 0.0
    assert row.pu_zone == 10 and dict(out.dtypes)["pu_zone"] == "int"
    assert row.duration_min == pytest.approx(30.0)
    # Null fare and miles are expected for fhv; the rules must keep the row.
    assert apply_rules(out, 2024, 1).count() == 1


def test_clean_handles_missing_cbd_fee(spark):
    from cityflow.batch.clean_trips import normalize

    raw = _yellow_df(spark, [_yellow_row(datetime(2024, 3, 1, 9), datetime(2024, 3, 1, 9, 20))])
    assert "cbd_congestion_fee" not in raw.columns

    row = normalize(raw, "yellow").collect()[0]
    assert row.cbd_fee == 0.0


def test_normalize_fhvhv_with_cbd_fee(spark):
    from cityflow.batch.clean_trips import normalize

    raw = spark.createDataFrame(
        [
            (
                "HV0003",
                datetime(2025, 2, 1, 9),
                datetime(2025, 2, 1, 9, 25),
                161,
                237,
                3.4,
                25.0,
                1.5,
                1.5,
            )
        ],
        "hvfhs_license_num string, pickup_datetime timestamp, dropoff_datetime timestamp, "
        "PULocationID long, DOLocationID long, trip_miles double, base_passenger_fare double, "
        "tolls double, cbd_congestion_fee double",
    )
    row = normalize(raw, "fhvhv").collect()[0]
    assert (row.trip_miles, row.fare, row.tolls, row.cbd_fee) == (3.4, 25.0, 1.5, 1.5)
    assert (row.year, row.month) == (2025, 2)


def test_clean_drops_bad_rows(spark):
    from cityflow.batch.clean_trips import apply_rules

    t = datetime(2024, 1, 10, 12, 0)

    def row(pu=161, do=237, dur=15.0, miles=2.0, fare=10.0, pickup=t, year=2024, month=1):
        return ("yellow", pickup, pickup, pu, do, miles, dur, fare, 0.0, 0.0, year, month)

    rows = [
        row(),  # good
        row(pu=None),  # null zone
        row(do=264),  # unknown zone
        row(pu=0),  # out-of-range zone
        row(dur=0.0),  # zero duration
        row(dur=-3.0),  # negative duration
        row(dur=241.0),  # too long
        row(miles=-1.0),  # negative miles
        row(miles=201.0),  # too far
        row(fare=-5.0),  # negative fare
        row(pickup=datetime(2023, 12, 31, 23, 59), year=2023, month=12),  # outside month
    ]
    out = apply_rules(_clean_df(spark, rows), 2024, 1).collect()

    assert len(out) == 1
    assert out[0].pu_zone == 161 and out[0].duration_min == 15.0


def test_clean_month_counts(spark, hadoop_fs, tmp_path):
    from cityflow.batch.clean_trips import clean_month

    settings = Settings(
        data_dir=tmp_path, lake_uri=str(tmp_path / "lake"), postgres_dsn="", kafka_bootstrap=""
    )
    raw = _yellow_df(
        spark,
        [
            _yellow_row(datetime(2024, 1, 2, 8), datetime(2024, 1, 2, 8, 20)),
            _yellow_row(datetime(2024, 1, 2, 9), datetime(2024, 1, 2, 9, 10), pu=265),
            _yellow_row(datetime(2023, 12, 31, 23), datetime(2024, 1, 1, 0, 5)),
        ],
    )
    raw.write.parquet(settings.lake("raw", "tlc", "yellow", "yellow_tripdata_2024-01.parquet"))

    stats = clean_month(spark, "yellow", 2024, 1, settings)

    assert stats == {"records_in": 3, "records_out": 1, "records_dropped": 2}
    assert stats["records_in"] == stats["records_out"] + stats["records_dropped"]
    clean = spark.read.parquet(settings.lake("clean", "trips"))
    assert clean.count() == 1
    assert set(clean.columns) == set(CLEAN_COLUMNS)

    # A rerun overwrites only its own partition and does not duplicate rows.
    clean_month(spark, "yellow", 2024, 1, settings)
    assert spark.read.parquet(settings.lake("clean", "trips")).count() == 1


@pytest.mark.spark
def test_clean_month_writes_run_row(spark, hadoop_fs, tmp_path):
    import glob

    from cityflow.batch.clean_trips import clean_month

    settings = Settings(
        data_dir=tmp_path, lake_uri=str(tmp_path / "lake"), postgres_dsn="", kafka_bootstrap=""
    )
    raw = _yellow_df(
        spark,
        [
            _yellow_row(datetime(2024, 1, 2, 8), datetime(2024, 1, 2, 8, 20)),
            _yellow_row(datetime(2024, 1, 2, 9), datetime(2024, 1, 2, 9, 10), pu=265),
        ],
    )
    raw.write.parquet(settings.lake("raw", "tlc", "yellow", "yellow_tripdata_2024-01.parquet"))

    clean_month(spark, "yellow", 2024, 1, settings)

    run_dirs = glob.glob(settings.lake("_runs", "clean_trips-*"))
    assert len(run_dirs) == 1
    row = spark.read.json(run_dirs[0]).collect()[0]
    assert (row.job, row.status) == ("clean_trips", "success")
    assert (row.records_in, row.records_out, row.records_dropped) == (2, 1, 1)
