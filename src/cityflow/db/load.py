"""Load local copies of lake datasets (Parquet or JSON) into PostgreSQL with upserts.

Run: python -m cityflow.db.load zone_hour [--data-dir data]
First copy the dataset from the cluster: scripts/dataproc/pull.sh agg/zone_hour
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.dataset as ds
import pyarrow.json as pa_json

from cityflow.config import get_settings
from cityflow.db.writer import upsert_rows


@dataclass(frozen=True)
class LoadSpec:
    path: str  # relative to the data dir, same as the lake subpath
    table: str
    key_cols: tuple[str, ...]
    fmt: str  # "parquet" (hive partitions) or "json" (JSON lines)
    columns: tuple[str, ...]  # table columns; other columns (partitions) are dropped
    time_cols: tuple[str, ...] = ()  # timestamptz columns


DATASETS: dict[str, LoadSpec] = {
    "zone_hour": LoadSpec(
        path="agg/zone_hour",
        table="zone_hour_demand",
        key_cols=("zone_id", "hour_ts", "service"),
        fmt="parquet",
        columns=(
            "zone_id",
            "hour_ts",
            "service",
            "pickups",
            "dropoffs",
            "avg_duration_min",
            "avg_fare",
            "cbd_fee_total",
        ),
        time_cols=("hour_ts",),
    ),
    "weather_hourly": LoadSpec(
        path="agg/weather_hourly",
        table="weather_hourly",
        key_cols=("hour_ts",),
        fmt="parquet",
        columns=("hour_ts", "temp_c", "precip_mm", "snow_mm"),
        time_cols=("hour_ts",),
    ),
    "subway_zone_hour": LoadSpec(
        path="agg/subway_zone_hour",
        table="subway_hourly_zone",
        key_cols=("zone_id", "hour_ts"),
        fmt="parquet",
        columns=("zone_id", "hour_ts", "entries"),
        time_cols=("hour_ts",),
    ),
    "zones": LoadSpec(
        path="ref/zones",
        table="zones",
        key_cols=("zone_id",),
        fmt="parquet",
        columns=("zone_id", "borough", "zone", "service_zone", "in_cbd"),
    ),
    "demand_baseline": LoadSpec(
        path="agg/demand_baseline",
        table="demand_baseline",
        key_cols=("zone_id", "hour_of_week"),
        fmt="parquet",
        columns=(
            "zone_id",
            "hour_of_week",
            "mean_pickups",
            "std_pickups",
            "mean_duration",
            "std_duration",
        ),
    ),
    "forecasts": LoadSpec(
        path="agg/forecasts",
        table="forecasts",
        key_cols=("zone_id", "target_hour", "horizon_h", "model"),
        fmt="parquet",
        columns=("zone_id", "target_hour", "horizon_h", "model", "predicted", "actual"),
        time_cols=("target_hour",),
    ),
    "forecast_metrics": LoadSpec(
        path="agg/forecast_metrics",
        table="forecast_metrics",
        key_cols=("model", "horizon_h", "eval_start"),
        fmt="parquet",
        columns=("model", "horizon_h", "eval_start", "mae", "mape"),
        time_cols=("eval_start",),
    ),
    "runs": LoadSpec(
        path="_runs",
        table="pipeline_runs",
        key_cols=("run_id",),
        fmt="json",
        columns=(
            "run_id",
            "job",
            "started_at",
            "finished_at",
            "records_in",
            "records_out",
            "records_dropped",
            "late_records",
            "status",
        ),
        time_cols=("started_at", "finished_at"),
    ),
}


def _data_files(root: Path, suffix: str) -> list[Path]:
    """Return data files under root. Skip Spark marker files such as _SUCCESS and .crc."""
    return sorted(
        p for p in root.rglob(f"*{suffix}") if p.is_file() and not p.name.startswith(("_", "."))
    )


def _read_batches(spec: LoadSpec, root: Path) -> Iterator[list[dict]]:
    if spec.fmt == "parquet":
        # Read only .parquet files: other files (e.g. the dashboard's zones.geojson) may sit there.
        dataset = ds.dataset(
            [str(p) for p in _data_files(root, ".parquet")],
            format="parquet",
            partitioning="hive",
            partition_base_dir=str(root),
        )
        present = [c for c in spec.columns if c in dataset.schema.names]
        for batch in dataset.to_batches(columns=present):
            yield batch.to_pylist()
    elif spec.fmt == "json":
        for path in _data_files(root, ".json"):
            yield pa_json.read_json(path).to_pylist()
    else:
        raise ValueError(f"unknown format {spec.fmt!r}")


def _to_utc(value):
    """Return a timezone-aware datetime. Naive values are UTC (see hour_ts in aggregate.py)."""
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value


def _rows(spec: LoadSpec, root: Path) -> Iterator[dict]:
    for batch in _read_batches(spec, root):
        for raw in batch:
            row = {c: raw.get(c) for c in spec.columns}
            for c in spec.time_cols:
                row[c] = _to_utc(row[c])
            yield row


def load_dataset(conn, name: str, data_dir: Path, batch_size: int = 50_000) -> int:
    """Upsert the local copy of dataset `name` into its table. Return the rows written.

    The caller owns the transaction: commit, or use `with connect() as conn:`.
    """
    if name not in DATASETS:
        raise KeyError(f"unknown dataset {name!r}; expected one of {sorted(DATASETS)}")
    spec = DATASETS[name]
    root = Path(data_dir) / spec.path
    if not root.exists():
        raise FileNotFoundError(f"{root} not found; run scripts/dataproc/pull.sh {spec.path}")
    keys = list(spec.key_cols)
    written = 0
    buf: list[dict] = []
    for row in _rows(spec, root):
        buf.append(row)
        if len(buf) >= batch_size:
            written += upsert_rows(conn, spec.table, buf, keys)
            buf = []
    if buf:
        written += upsert_rows(conn, spec.table, buf, keys)
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Upsert a local lake dataset into PostgreSQL.")
    parser.add_argument("dataset", choices=sorted(DATASETS))
    parser.add_argument("--data-dir", type=Path, default=get_settings().data_dir)
    parser.add_argument("--batch-size", type=int, default=50_000)
    args = parser.parse_args(argv)

    from cityflow.db import connect

    with connect() as conn:
        n = load_dataset(conn, args.dataset, args.data_dir, args.batch_size)
    print(f"{args.dataset}: {n} rows upserted into {DATASETS[args.dataset].table}")
    return n


if __name__ == "__main__":
    main()
