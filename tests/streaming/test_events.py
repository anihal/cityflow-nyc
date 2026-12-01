import json
import math
import re
from datetime import datetime

from cityflow.streaming.events import trip_to_event


def test_trip_to_event_yellow():
    row = {
        "tpep_pickup_datetime": datetime(2024, 1, 1, 0, 3, 11),
        "tpep_dropoff_datetime": datetime(2024, 1, 1, 0, 15, 40),
        "PULocationID": 161,
        "DOLocationID": 237,
        "trip_distance": 2.1,
        "fare_amount": 14.2,
    }
    ev = trip_to_event(row, "yellow", seq=123, year=2024, month=1)
    assert ev["event_id"] == "yellow-2024-01-000123"
    assert ev["service"] == "yellow"
    assert ev["pickup_ts"] == "2024-01-01T00:03:11"
    assert ev["dropoff_ts"] == "2024-01-01T00:15:40"
    assert ev["pu_zone"] == 161 and ev["do_zone"] == 237
    assert ev["trip_miles"] == 2.1 and ev["fare"] == 14.2
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", ev["emitted_at"])
    json.dumps(ev)  # must be JSON-serializable


def test_trip_to_event_green():
    row = {
        "lpep_pickup_datetime": datetime(2024, 1, 1, 1, 0, 0),
        "lpep_dropoff_datetime": datetime(2024, 1, 1, 1, 10, 0),
        "PULocationID": 74,
        "DOLocationID": 75,
        "trip_distance": 1.0,
        "fare_amount": 8.0,
    }
    ev = trip_to_event(row, "green", seq=1, year=2024, month=1)
    assert ev["pickup_ts"] == "2024-01-01T01:00:00"
    assert ev["dropoff_ts"] == "2024-01-01T01:10:00"
    assert ev["pu_zone"] == 74 and ev["fare"] == 8.0


def test_trip_to_event_fhvhv():
    row = {
        "pickup_datetime": datetime(2024, 2, 3, 4, 5, 6),
        "dropoff_datetime": datetime(2024, 2, 3, 4, 25, 6),
        "PULocationID": 132,
        "DOLocationID": 48,
        "trip_miles": 17.5,
        "base_passenger_fare": 52.3,
    }
    ev = trip_to_event(row, "fhvhv", seq=7, year=2024, month=2)
    assert ev["event_id"] == "fhvhv-2024-02-000007"
    assert ev["pu_zone"] == 132 and ev["do_zone"] == 48
    assert ev["trip_miles"] == 17.5 and ev["fare"] == 52.3


def test_trip_to_event_fhv_has_no_fare():
    row = {
        "pickup_datetime": datetime(2024, 1, 5, 8, 0, 0),
        "dropOff_datetime": datetime(2024, 1, 5, 8, 30, 0),
        "PUlocationID": 10.0,  # FHV files store zones as floats
        "DOlocationID": 20.0,
    }
    ev = trip_to_event(row, "fhv", seq=0, year=2024, month=1)
    assert ev["pu_zone"] == 10 and isinstance(ev["pu_zone"], int)
    assert ev["dropoff_ts"] == "2024-01-05T08:30:00"
    assert ev["trip_miles"] is None and ev["fare"] is None


def test_trip_to_event_drops_zone_264():
    row = {
        "tpep_pickup_datetime": datetime(2024, 1, 1),
        "tpep_dropoff_datetime": datetime(2024, 1, 1, 0, 5),
        "PULocationID": 264,
        "DOLocationID": 1,
        "trip_distance": 1.0,
        "fare_amount": 5.0,
    }
    assert trip_to_event(row, "yellow", seq=1, year=2024, month=1) is None


def test_trip_to_event_drops_missing_zone():
    row = {
        "pickup_datetime": datetime(2024, 1, 1),
        "dropOff_datetime": datetime(2024, 1, 1, 0, 5),
        "PUlocationID": float("nan"),
        "DOlocationID": None,
    }
    assert trip_to_event(row, "fhv", seq=1, year=2024, month=1) is None


def test_trip_to_event_nan_numeric_is_null():
    row = {
        "tpep_pickup_datetime": datetime(2024, 1, 1),
        "tpep_dropoff_datetime": datetime(2024, 1, 1, 0, 5),
        "PULocationID": 1,
        "DOLocationID": 2,
        "trip_distance": math.nan,
        "fare_amount": None,
    }
    ev = trip_to_event(row, "yellow", seq=1, year=2024, month=1)
    assert ev["trip_miles"] is None and ev["fare"] is None
    assert "NaN" not in json.dumps(ev)
