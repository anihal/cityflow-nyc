"""Structured Streaming job: Kafka trip events -> 15-minute pickup demand per zone -> PostgreSQL.

Pipeline: Kafka ``TRIPS_TOPIC`` -> ``parse_events`` -> ``zone_windows`` (30-minute watermark,
15-minute tumbling windows by pickup zone) -> ``foreachBatch(write_batch)`` -> upsert into
``stream_zone_15min``. One ``pipeline_runs`` row (job ``zone_demand_stream``) tracks each run.

Output mode: ``update``. Each micro-batch emits only the windows whose counts changed, with the
full running count (not a delta). A window can therefore appear in several batches; the upsert
on (zone_id, window_start) overwrites the older value, so the table always holds the latest
count. Spark replays a failed batch with the same batch id, and the upsert makes that replay
harmless. ``append`` mode would wait for the watermark to pass each window end (45+ minutes of
event time) before it shows anything, which is too slow for a live dashboard.

Late records: Spark drops events older than the watermark (latest pickup seen minus 30 minutes)
before they reach the window state. The query progress reports them as
``stateOperators[*].numRowsDroppedByWatermark``. ``main`` polls ``query.recentProgress`` once per
trigger interval, counts each progress once (``StreamRunTracker.observe``), and writes the sum
to ``pipeline_runs.late_records``. ``records_in`` is the sum of ``numInputRows``;
``records_out`` is the number of window rows upserted.
Spark 3.4+ filters late input with the watermark of the previous batch (the eviction watermark
moves one batch earlier). So a late event is dropped and counted from the second batch after
the watermark passes it. Until then it still updates its window, if that window is in state.

``is_late`` in ``stream_zone_15min`` keeps its default (false): a dropped event never reaches a
window row, so the late count lives in ``pipeline_runs`` only.

Run (Docker stack up; the ``spark`` image has the Kafka connector jars in /opt/spark/jars):
    docker compose exec spark spark-submit /opt/cityflow/src/cityflow/streaming/zone_demand_stream.py
Replay a test run that stops when Kafka has no more data:
    docker compose exec spark spark-submit \
        /opt/cityflow/src/cityflow/streaming/zone_demand_stream.py --available-now
``python -m cityflow.streaming.zone_demand_stream`` also works in that container, because
``SPARK_HOME=/opt/spark`` points PySpark at the same jars.
"""

from __future__ import annotations

import argparse
import functools
import logging
import threading
from collections.abc import Callable, Iterable
from datetime import UTC, datetime

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from cityflow.config import TRIPS_TOPIC, get_settings
from cityflow.db.writer import upsert_rows
from cityflow.runs import RunStats, utcnow

log = logging.getLogger(__name__)

JOB = "zone_demand_stream"
WATERMARK = "30 minutes"
WINDOW = "15 minutes"
STREAM_TABLE = "stream_zone_15min"
STREAM_KEYS = ["zone_id", "window_start"]
RUNS_TABLE = "pipeline_runs"
RUNS_KEYS = ["run_id"]

# The Kafka trip event JSON (roadmap, Sprint 1 contract). Timestamps travel as ISO strings;
# parse_events converts them to TimestampType.
EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("service", StringType()),
        StructField("pickup_ts", StringType()),
        StructField("dropoff_ts", StringType()),
        StructField("pu_zone", IntegerType()),
        StructField("do_zone", IntegerType()),
        StructField("trip_miles", DoubleType()),
        StructField("fare", DoubleType()),
        StructField("emitted_at", StringType()),
    ]
)
_TIMESTAMP_FIELDS = ("pickup_ts", "dropoff_ts", "emitted_at")


def parse_events(raw: DataFrame) -> DataFrame:
    """Return the EVENT_SCHEMA columns from the Kafka ``value`` column, with timestamps typed.

    ``value`` may be binary (Kafka source) or string (text file source). Rows without a
    ``pickup_ts`` or ``pu_zone`` (also bad JSON) cannot go in a window and are dropped here.
    """
    parsed = raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select(
        "e.*"
    )
    # The session runs in UTC, so to_timestamp keeps the New York wall-clock value unchanged.
    for name in _TIMESTAMP_FIELDS:
        parsed = parsed.withColumn(name, F.to_timestamp(name))
    return parsed.where(F.col("pickup_ts").isNotNull() & F.col("pu_zone").isNotNull())


def zone_windows(events: DataFrame) -> DataFrame:
    """Count pickups per pickup zone in 15-minute tumbling windows, with a 30-minute watermark.

    Columns: zone_id, window_start, pickups, avg_duration_min. On a batch DataFrame the
    watermark has no effect.
    """
    duration_min = (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60.0
    return (
        events.withWatermark("pickup_ts", WATERMARK)
        .groupBy(F.window("pickup_ts", WINDOW), F.col("pu_zone"))
        .agg(
            F.count(F.lit(1)).alias("pickups"),
            F.avg(duration_min).alias("avg_duration_min"),
        )
        .select(
            F.col("pu_zone").cast("int").alias("zone_id"),
            F.col("window.start").alias("window_start"),
            F.col("pickups").cast("int").alias("pickups"),
            F.col("avg_duration_min"),
        )
    )


def late_rows(progress: dict) -> int:
    """Return the rows dropped by the watermark in one query progress (a ``recentProgress`` item)."""
    return sum(
        int(op.get("numRowsDroppedByWatermark", 0)) for op in progress.get("stateOperators") or []
    )


class StreamRunTracker:
    """Hold the ``pipeline_runs`` row for one run of the stream.

    ``write_batch`` (the foreachBatch thread) and ``main`` (polling thread) both update it,
    so every change takes the lock.
    """

    def __init__(self, stats: RunStats | None = None):
        self.stats = stats or RunStats(job=JOB)
        self._lock = threading.Lock()
        self._seen: set[tuple[str, int]] = set()

    def add_output(self, rows: int) -> None:
        with self._lock:
            self.stats.records_out += rows

    def observe(self, progresses: Iterable[dict]) -> bool:
        """Add input and late counts from progresses not seen before. Return True on a change.

        A progress is identified by (timestamp, batchId): idle progress reports can repeat a
        batch id. ``recentProgress`` only drops old items, so we keep only the current keys.
        """
        changed = False
        with self._lock:
            keys = set()
            for p in progresses:
                key = (str(p.get("timestamp")), int(p.get("batchId", -1)))
                keys.add(key)
                if key in self._seen:
                    continue
                self.stats.records_in += int(p.get("numInputRows", 0))
                self.stats.late_records += late_rows(p)
                changed = True
            self._seen = keys
        return changed

    def row(self) -> dict:
        with self._lock:
            return self.stats.as_row()

    def finish(self, status: str) -> None:
        with self._lock:
            self.stats.finish(status)


def _to_db_row(row, updated_at: datetime) -> dict:
    # window_start comes as epoch seconds, so the Python time zone cannot shift it. The value is
    # the New York wall-clock window start, stored as timestamptz at UTC offset 0 (roadmap rule).
    return {
        "zone_id": int(row["zone_id"]),
        "window_start": datetime.fromtimestamp(row["window_start_epoch"], UTC),
        "pickups": int(row["pickups"]),
        "avg_duration_min": row["avg_duration_min"],
        "updated_at": updated_at,
    }


def write_run_row(
    dsn: str,
    tracker: StreamRunTracker,
    upsert: Callable = upsert_rows,
    connect: Callable = psycopg.connect,
) -> None:
    """Upsert the tracker's ``pipeline_runs`` row."""
    with connect(dsn) as conn:
        upsert(conn, RUNS_TABLE, [tracker.row()], RUNS_KEYS)


def write_batch(
    batch_df: DataFrame,
    batch_id: int,
    dsn: str,
    *,
    tracker: StreamRunTracker | None = None,
    upsert: Callable = upsert_rows,
    connect: Callable = psycopg.connect,
) -> None:
    """foreachBatch sink: upsert the batch's windows into ``stream_zone_15min``.

    In ``update`` mode a batch holds the latest full count of each changed window, so an
    upsert with ``updated_at = now()`` is correct and a replayed batch is harmless. With a
    ``tracker``, the same transaction also upserts the run row (records_out so far).
    ``upsert`` and ``connect`` are injectable so tests need no PostgreSQL. A batch holds at
    most 263 zones x a few open windows, so ``collect`` is small.
    """
    rows = batch_df.select(
        "zone_id",
        F.col("window_start").cast("long").alias("window_start_epoch"),
        "pickups",
        "avg_duration_min",
    ).collect()
    if not rows:
        return
    now = utcnow()
    db_rows = [_to_db_row(r, now) for r in rows]
    if tracker is not None:
        tracker.add_output(len(db_rows))
    with connect(dsn) as conn:
        upsert(conn, STREAM_TABLE, db_rows, STREAM_KEYS)
        if tracker is not None:
            upsert(conn, RUNS_TABLE, [tracker.row()], RUNS_KEYS)
    log.info("batch %d: upserted %d window rows", batch_id, len(db_rows))


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Stream 15-minute zone demand into PostgreSQL.")
    parser.add_argument("--bootstrap", default=settings.kafka_bootstrap)
    parser.add_argument("--topic", default=TRIPS_TOPIC)
    parser.add_argument("--checkpoint", default=settings.lake("checkpoints", "zone_demand"))
    parser.add_argument("--trigger-seconds", type=int, default=10)
    parser.add_argument("--dsn", default=settings.postgres_dsn)
    parser.add_argument(
        "--starting-offsets",
        default="earliest",
        help="Kafka startingOffsets on the first run; the checkpoint wins after that",
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="process the data in Kafka now, then stop (tests and demos)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from cityflow.batch.spark import get_spark

    spark = get_spark("cityflow-zone-demand-stream")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    tracker = StreamRunTracker()
    writer = (
        zone_windows(parse_events(raw))
        .writeStream.queryName(JOB)
        .outputMode("update")
        .foreachBatch(functools.partial(write_batch, dsn=args.dsn, tracker=tracker))
        .option("checkpointLocation", args.checkpoint)
    )
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{args.trigger_seconds} seconds")

    write_run_row(args.dsn, tracker)
    query = writer.start()
    log.info("started %s (run %s)", JOB, tracker.stats.run_id)
    status = "failed"
    try:
        while query.isActive:
            query.awaitTermination(args.trigger_seconds)
            if tracker.observe(query.recentProgress):
                write_run_row(args.dsn, tracker)
        query.awaitTermination()  # raises StreamingQueryException when the query failed
        status = "success"
    except KeyboardInterrupt:
        query.stop()
        status = "stopped"
    finally:
        tracker.observe(query.recentProgress)
        tracker.finish(status)
        write_run_row(args.dsn, tracker)
        log.info("run %s: %s", tracker.stats.run_id, tracker.row())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
