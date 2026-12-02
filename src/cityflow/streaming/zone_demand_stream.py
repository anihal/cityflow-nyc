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

Anomalies (``AnomalyFlagger``): ``write_batch`` scores windows with ``cityflow.ml.anomaly.score``
against ``demand_baseline`` (read from PostgreSQL once per query, at the first batch) and upserts
``anomalies`` in the same transaction as the window rows.
- Pickup spikes (z > 3) are flagged at once, while the window is still open. A window count only
  grows, so more events never undo a spike. Later batches overwrite the row with the new count.
- Everything else (pickup drops, z < -3, and both directions of avg_duration_min) waits until the
  window is final, because an open window is still filling. Then the flagger reads the final
  counts from ``stream_zone_15min`` and scores every baseline zone x final window (dense: a zone
  without a row has 0 pickups). A final window counts only when its citywide pickups reach
  ``min_coverage`` (default 0.2) x the citywide expected total for its hour_of_week. So a gap or
  jump in event time, or a stray out-of-month trip in a raw TLC file, does not become a window
  of drops in every zone. The cost: a citywide collapse of more than 80% is not flagged.
- Final means: window end <= observed watermark. The observed watermark is the latest window
  start of the earlier batches minus 30 minutes. That window holds the latest event time, so the
  value is a lower bound of Spark's watermark one batch back. Spark keeps a window in state, and
  late events can still change it, until the batch after the watermark passes its end (see "Late
  records"); the one-batch lag covers that. So a replay that stops leaves its last ~45 minutes
  of windows open, and a backlog read in one batch becomes final only in the next batch (use
  ``--max-offsets-per-trigger`` to split it).
- After a restart, the flagger starts again at the first window of the new run's first batch.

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
from psycopg.rows import dict_row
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
from cityflow.ml.anomaly import ANOMALY_COLUMNS, BASELINE_COLUMNS, hour_of_week, score
from cityflow.runs import RunStats, utcnow

log = logging.getLogger(__name__)

JOB = "zone_demand_stream"
WATERMARK = "30 minutes"
WINDOW = "15 minutes"
STREAM_TABLE = "stream_zone_15min"
STREAM_KEYS = ["zone_id", "window_start"]
RUNS_TABLE = "pipeline_runs"
RUNS_KEYS = ["run_id"]
ANOMALY_TABLE = "anomalies"
ANOMALY_KEYS = ["zone_id", "window_start", "metric"]
WATERMARK_SECONDS = 30 * 60
BASELINE_SCHEMA = (
    "zone_id int, hour_of_week int, mean_pickups double, std_pickups double, "
    "mean_duration double, std_duration double"
)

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


def load_baseline(dsn: str) -> list[dict]:
    """Return all ``demand_baseline`` rows from PostgreSQL."""
    cols = ", ".join(BASELINE_COLUMNS)
    with psycopg.connect(dsn) as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute(f"SELECT {cols} FROM demand_baseline")
        return cur.fetchall()


def read_windows(conn, start: datetime, end: datetime) -> list[dict]:
    """Return ``stream_zone_15min`` rows with ``start <= window_start < end``."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT zone_id, window_start, pickups, avg_duration_min FROM stream_zone_15min"
            " WHERE window_start >= %s AND window_start < %s",
            (start, end),
        )
        return cur.fetchall()


def _anomaly_rows(df: DataFrame) -> list[dict]:
    # Collect window_start as epoch seconds, like write_batch, so the Python time zone
    # cannot shift it.
    rows = df.select(
        *[F.col(c).cast("long").alias(c) if c == "window_start" else c for c in ANOMALY_COLUMNS]
    ).collect()
    out = []
    for r in rows:
        row = r.asDict()
        row["window_start"] = datetime.fromtimestamp(row["window_start"], UTC)
        out.append(row)
    return out


class AnomalyFlagger:
    """Flag anomalies in the stream's windows. Use one instance per query (module docstring).

    ``load_baseline(dsn)`` and ``read_windows(conn, start, end)`` are injectable for tests.
    """

    def __init__(
        self,
        load_baseline: Callable[[str], list[dict]] = load_baseline,
        read_windows: Callable = read_windows,
        z: float = 3.0,
        min_expected: float = 1.0,
        min_coverage: float = 0.2,
    ):
        self._load_baseline = load_baseline
        self._read_windows = read_windows
        self.z = z
        self.min_expected = min_expected
        self.min_coverage = min_coverage
        self._baseline: DataFrame | None = None
        self._loaded = False
        self.max_window_start: int | None = None  # epoch seconds, over earlier batches
        self.final_from: int | None = None  # first window start not yet scored as final

    def enabled(self, spark, dsn: str) -> bool:
        """Load the baseline at the first call. Return False when it is empty."""
        if not self._loaded:
            rows = self._load_baseline(dsn)
            self._loaded = True
            if rows:
                data = [tuple(r[c] for c in BASELINE_COLUMNS) for r in rows]
                self._baseline = spark.createDataFrame(data, BASELINE_SCHEMA).cache()
                log.info("anomalies: loaded %d baseline rows", len(rows))
            else:
                log.warning("anomalies: demand_baseline is empty; no anomaly flags")
        return self._baseline is not None

    def spikes(self, batch_df: DataFrame) -> list[dict]:
        """Return pickup spikes (z above the limit) in the batch's windows, final or not."""
        flagged = score(batch_df, self._baseline, self.z, self.min_expected)
        return _anomaly_rows(flagged.where((F.col("metric") == "pickups") & (F.col("z_score") > 0)))

    def advance(self, window_starts: list[int]) -> tuple[int, int] | None:
        """Return the [start, end) epoch range of windows that became final, then add this batch.

        The range uses the watermark of the earlier batches only (module docstring).
        """
        final = None
        if self.max_window_start is not None and self.final_from is not None:
            end = self.max_window_start - WATERMARK_SECONDS
            if end > self.final_from:
                final = (self.final_from, end)
                self.final_from = end
        if window_starts:
            if self.final_from is None:
                self.final_from = min(window_starts)
            top = max(window_starts)
            if self.max_window_start is None or top > self.max_window_start:
                self.max_window_start = top
        return final

    def final_anomalies(self, conn, spark, start: int, end: int) -> list[dict]:
        """Score every baseline zone x covered window in [start, end) with its final count."""
        rows = self._read_windows(
            conn, datetime.fromtimestamp(start, UTC), datetime.fromtimestamp(end, UTC)
        )
        observed = spark.createDataFrame(
            [
                (
                    int(r["zone_id"]),
                    int(r["window_start"].timestamp()),
                    r["pickups"],
                    r["avg_duration_min"],
                )
                for r in rows
            ],
            "zone_id int, window_epoch long, pickups int, avg_duration_min double",
        )
        # Only windows with enough pickups citywide (module docstring): a gap in event time
        # or a stray old event does not turn into a window of drops in every zone.
        citywide = self._baseline.groupBy("hour_of_week").agg(
            F.sum("mean_pickups").alias("expected_total")
        )
        windows = (
            observed.groupBy("window_epoch")
            .agg(F.sum("pickups").alias("total"))
            .withColumn("hour_of_week", hour_of_week(F.col("window_epoch").cast("timestamp")))
            .join(citywide, "hour_of_week", "left")
            .where(F.col("total") >= F.coalesce("expected_total", F.lit(0.0)) * self.min_coverage)
            .select("window_epoch")
        )
        zones = self._baseline.select("zone_id").distinct()
        dense = (
            zones.crossJoin(windows)
            .join(observed, ["zone_id", "window_epoch"], "left")
            .select(
                "zone_id",
                F.col("window_epoch").cast("timestamp").alias("window_start"),
                F.coalesce("pickups", F.lit(0)).alias("pickups"),
                "avg_duration_min",
            )
        )
        return _anomaly_rows(score(dense, self._baseline, self.z, self.min_expected))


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
    flagger: AnomalyFlagger | None = None,
    upsert: Callable = upsert_rows,
    connect: Callable = psycopg.connect,
) -> None:
    """foreachBatch sink: upsert the batch's windows into ``stream_zone_15min``.

    In ``update`` mode a batch holds the latest full count of each changed window, so an
    upsert with ``updated_at = now()`` is correct and a replayed batch is harmless. With a
    ``tracker``, the same transaction also upserts the run row (records_out so far). With a
    ``flagger``, the same transaction also upserts ``anomalies`` (module docstring); a batch
    without rows still writes when windows became final.
    ``upsert`` and ``connect`` are injectable so tests need no PostgreSQL. A batch holds at
    most 263 zones x a few open windows, so ``collect`` is small.
    """
    rows = batch_df.select(
        "zone_id",
        F.col("window_start").cast("long").alias("window_start_epoch"),
        "pickups",
        "avg_duration_min",
    ).collect()
    spark = batch_df.sparkSession
    use_flags = flagger is not None and (bool(rows) or flagger.max_window_start is not None)
    use_flags = use_flags and flagger.enabled(spark, dsn)
    spikes: list[dict] = []
    final = None
    if use_flags:
        if rows:
            spikes = flagger.spikes(batch_df)
        final = flagger.advance([int(r["window_start_epoch"]) for r in rows])
    if not rows and final is None:
        return
    now = utcnow()
    db_rows = [_to_db_row(r, now) for r in rows]
    if tracker is not None:
        tracker.add_output(len(db_rows))
    n_flags = 0
    with connect(dsn) as conn:
        if db_rows:
            upsert(conn, STREAM_TABLE, db_rows, STREAM_KEYS)
        if use_flags:
            # Final scores run after the window upsert, so they see this batch's counts.
            # A final score replaces an earlier spike row with the same key.
            flags = {(a["zone_id"], a["window_start"], a["metric"]): a for a in spikes}
            if final is not None:
                for a in flagger.final_anomalies(conn, spark, *final):
                    flags[(a["zone_id"], a["window_start"], a["metric"])] = a
            if flags:
                n_flags = upsert(conn, ANOMALY_TABLE, list(flags.values()), ANOMALY_KEYS)
        if tracker is not None:
            upsert(conn, RUNS_TABLE, [tracker.row()], RUNS_KEYS)
    log.info("batch %d: upserted %d window rows, %d anomaly rows", batch_id, len(db_rows), n_flags)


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
        "--max-offsets-per-trigger",
        type=int,
        default=None,
        help="Kafka maxOffsetsPerTrigger: split a backlog into several batches",
    )
    parser.add_argument(
        "--no-anomalies", action="store_true", help="do not score windows against the baseline"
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
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
    )
    if args.max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
    raw = reader.load()
    tracker = StreamRunTracker()
    flagger = None if args.no_anomalies else AnomalyFlagger()
    writer = (
        zone_windows(parse_events(raw))
        .writeStream.queryName(JOB)
        .outputMode("update")
        .foreachBatch(
            functools.partial(write_batch, dsn=args.dsn, tracker=tracker, flagger=flagger)
        )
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
