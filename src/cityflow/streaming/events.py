"""Map one raw TLC trip record to the Kafka trip event (see the roadmap's shared contracts)."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

MIN_ZONE, MAX_ZONE = 1, 263

# Raw TLC column names per service (TLC data dictionaries). None = the service has no such column.
COLUMNS: dict[str, dict[str, str | None]] = {
    "yellow": {
        "pickup": "tpep_pickup_datetime",
        "dropoff": "tpep_dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "miles": "trip_distance",
        "fare": "fare_amount",
    },
    "green": {
        "pickup": "lpep_pickup_datetime",
        "dropoff": "lpep_dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "miles": "trip_distance",
        "fare": "fare_amount",
    },
    "fhv": {
        "pickup": "pickup_datetime",
        "dropoff": "dropOff_datetime",
        "pu_zone": "PUlocationID",
        "do_zone": "DOlocationID",
        "miles": None,
        "fare": None,
    },
    "fhvhv": {
        "pickup": "pickup_datetime",
        "dropoff": "dropoff_datetime",
        "pu_zone": "PULocationID",
        "do_zone": "DOLocationID",
        "miles": "trip_miles",
        "fare": "base_passenger_fare",
    },
}


def source_columns(service: str) -> list[str]:
    """Return the raw column names that trip_to_event reads for one service."""
    return [c for c in COLUMNS[service].values() if c is not None]


def _number(value: Any) -> float | None:
    """Return a float, or None for missing and NaN values (JSON has no NaN)."""
    if value is None:
        return None
    value = float(value)
    return None if math.isnan(value) else value


def _zone(value: Any) -> int | None:
    """Return a valid zone ID 1-263, or None."""
    number = _number(value)
    if number is None:
        return None
    zone = int(number)
    return zone if MIN_ZONE <= zone <= MAX_ZONE else None


def _ts(value: Any) -> str | None:
    if value is None:
        return None
    return value.strftime("%Y-%m-%dT%H:%M:%S")


def utc_now_iso() -> str:
    """Return the current UTC time as ISO 8601 with milliseconds and a Z suffix."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def trip_to_event(row: dict, service: str, seq: int, year: int, month: int) -> dict | None:
    """Return the Kafka trip event for one raw TLC row, or None when a zone is missing or invalid."""
    cols = COLUMNS[service]
    pu_zone = _zone(row.get(cols["pu_zone"]))
    do_zone = _zone(row.get(cols["do_zone"]))
    if pu_zone is None or do_zone is None:
        return None
    miles_col, fare_col = cols["miles"], cols["fare"]
    return {
        "event_id": f"{service}-{year:04d}-{month:02d}-{seq:06d}",
        "service": service,
        "pickup_ts": _ts(row.get(cols["pickup"])),
        "dropoff_ts": _ts(row.get(cols["dropoff"])),
        "pu_zone": pu_zone,
        "do_zone": do_zone,
        "trip_miles": _number(row.get(miles_col)) if miles_col else None,
        "fare": _number(row.get(fare_col)) if fare_col else None,
        "emitted_at": utc_now_iso(),
    }
