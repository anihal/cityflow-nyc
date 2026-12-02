"""Re-clean and re-aggregate a range of months for one service in one Spark app.

Use it after a cleaning rule changes. One app per service avoids a Spark start-up per month.

Run: python -m cityflow.batch.rebuild --service yellow --start 2024-01 --end 2025-06
"""

from __future__ import annotations

import argparse
import json

from cityflow.config import TLC_SERVICES, get_settings


def months(start: str, end: str) -> list[tuple[int, int]]:
    """Every (year, month) from `start` to `end` (YYYY-MM), both included."""
    y, m = map(int, start.split("-"))
    end_y, end_m = map(int, end.split("-"))
    if (y, m) > (end_y, end_m):
        raise ValueError(f"start {start} is after end {end}")
    out = []
    while (y, m) <= (end_y, end_m):
        out.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--service", required=True, choices=sorted(TLC_SERVICES))
    p.add_argument("--start", required=True, help="first month, YYYY-MM")
    p.add_argument("--end", required=True, help="last month, YYYY-MM")
    p.add_argument("--master", default=None)
    args = p.parse_args(argv)

    from cityflow.batch.aggregate import aggregate_month
    from cityflow.batch.clean_trips import clean_month
    from cityflow.batch.spark import get_spark

    settings = get_settings()
    spark = get_spark(f"cityflow-rebuild-{args.service}", args.master)
    for year, month in months(args.start, args.end):
        counts = clean_month(spark, args.service, year, month, settings)
        agg = aggregate_month(spark, args.service, year, month, settings).as_row()
        out = {"service": args.service, "year": year, "month": month, **counts}
        out["zone_hours"] = agg["records_out"]
        print(json.dumps(out), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
