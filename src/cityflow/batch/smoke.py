"""Smoke test job: read one raw TLC file from the lake and print its row count and schema."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from cityflow.config import TLC_SERVICES, get_settings


def raw_tlc_path(service: str, year: int, month: int) -> str:
    """Return the lake URI of one raw TLC file."""
    name = f"{TLC_SERVICES[service]}_{year:04d}-{month:02d}.parquet"
    return get_settings().lake("raw", "tlc", service, name)


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Print row count and schema of one raw TLC file.")
    parser.add_argument("--service", required=True, choices=sorted(TLC_SERVICES))
    parser.add_argument("--year", required=True, type=int)
    parser.add_argument("--month", required=True, type=int, choices=range(1, 13))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    path = raw_tlc_path(args.service, args.year, args.month)
    spark = SparkSession.builder.appName(f"cityflow-smoke-{args.service}").getOrCreate()
    try:
        df = spark.read.parquet(path)
        print(f"path: {path}")
        print(f"rows: {df.count()}")
        df.printSchema()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
