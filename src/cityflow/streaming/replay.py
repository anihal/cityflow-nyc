"""Replay a raw TLC Parquet file into Kafka in pickup-time order.

Memory: run_replay loads the needed columns of one whole file into memory to sort it by
pickup time. One month of yellow or green fits easily (a few hundred MB at most). An fhvhv
month (about 20M rows) needs a few GB; use a smaller file or a machine with enough RAM.
`limit` caps the events sent, not the rows read.

CLI:
    python -m cityflow.streaming.replay --file data/raw/tlc/yellow/yellow_tripdata_2024-01.parquet \
        --service yellow --speedup 60 --limit 100000
"""

from __future__ import annotations

import argparse
import itertools
import json
import logging
import math
import re
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from cityflow.config import TLC_SERVICES, TRIPS_TOPIC, get_settings
from cityflow.streaming.events import COLUMNS, source_columns, trip_to_event

log = logging.getLogger(__name__)

PROGRESS_EVERY = 10_000
READ_BATCH_ROWS = 100_000
_FILE_MONTH = re.compile(r"_(\d{4})-(\d{2})\.parquet$")


def _wait(prev: datetime, cur: datetime, speedup: float) -> float:
    if math.isinf(speedup):
        return 0.0
    return (cur - prev).total_seconds() / speedup


def replay_schedule(pickup_times: list[datetime], speedup: float) -> list[float]:
    """Return seconds to wait before each event, in sorted pickup order. The first wait is 0.0."""
    if speedup <= 0:
        raise ValueError("speedup must be > 0")
    times = sorted(pickup_times)
    if not times:
        return []
    return [0.0] + [_wait(a, b, speedup) for a, b in itertools.pairwise(times)]


def _file_year_month(path: Path, table: pa.Table, pickup_col: str) -> tuple[int, int]:
    """Return (year, month) from the TLC file name, else from the earliest pickup."""
    match = _FILE_MONTH.search(path.name)
    if match:
        return int(match.group(1)), int(match.group(2))
    first = table.column(pickup_col)[0].as_py()
    return first.year, first.month


def _read_sorted(path: Path, service: str) -> pa.Table:
    """Read the needed columns in batches, drop rows without a pickup time, sort by pickup."""
    pickup_col = COLUMNS[service]["pickup"]
    parquet = pq.ParquetFile(path)
    columns = [c for c in source_columns(service) if c in parquet.schema_arrow.names]
    if pickup_col not in columns:
        raise ValueError(f"{path} has no {pickup_col} column; is --service {service} right?")
    batches = list(parquet.iter_batches(batch_size=READ_BATCH_ROWS, columns=columns))
    table = pa.Table.from_batches(
        batches, schema=pa.schema([parquet.schema_arrow.field(c) for c in columns])
    )
    table = table.filter(pc.is_valid(table.column(pickup_col)))
    return table.sort_by([(pickup_col, "ascending")])


def run_replay(
    path: Path,
    service: str,
    speedup: float,
    limit: int | None,
    producer,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Send the trips of one TLC file to TRIPS_TOPIC in pickup order. Return the count sent."""
    if speedup <= 0:
        raise ValueError("speedup must be > 0")
    path = Path(path)
    pickup_col = COLUMNS[service]["pickup"]
    table = _read_sorted(path, service)
    if table.num_rows == 0:
        producer.flush()
        return 0
    year, month = _file_year_month(path, table, pickup_col)

    sent = 0
    last_pickup: datetime | None = None
    for batch in table.to_batches(max_chunksize=READ_BATCH_ROWS):
        for row in batch.to_pylist():
            if limit is not None and sent >= limit:
                break
            event = trip_to_event(row, service, seq=sent, year=year, month=month)
            if event is None:
                continue
            pickup = row[pickup_col]
            if last_pickup is not None:
                wait = _wait(last_pickup, pickup, speedup)
                if wait > 0:
                    sleep(wait)
            last_pickup = pickup
            producer.send(
                TRIPS_TOPIC,
                key=str(event["pu_zone"]).encode(),
                value=json.dumps(event).encode(),
            )
            sent += 1
            if sent % PROGRESS_EVERY == 0:
                log.info("sent %d events (pickup %s)", sent, event["pickup_ts"])
        else:
            continue
        break
    producer.flush()
    log.info("done: sent %d events from %s", sent, path)
    return sent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay a TLC Parquet file into Kafka.")
    parser.add_argument("--file", type=Path, required=True)
    parser.add_argument("--service", choices=sorted(TLC_SERVICES), required=True)
    parser.add_argument("--speedup", type=float, default=60.0, help="inf = no waiting")
    parser.add_argument("--limit", type=int, default=None)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from kafka import KafkaProducer  # only the CLI needs a real broker

    producer = KafkaProducer(bootstrap_servers=get_settings().kafka_bootstrap)
    try:
        run_replay(args.file, args.service, args.speedup, args.limit, producer)
    finally:
        producer.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
