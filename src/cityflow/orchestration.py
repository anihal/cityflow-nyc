"""Monthly pipeline steps for Airflow and for manual runs.

Each step is a shell command that runs from the repo root. Spark steps go to Dataproc
through `scripts/dataproc/submit.sh`. The Airflow DAG calls
``python -m cityflow.orchestration run-step <task_id> --year Y --month M``.

CLI:
    python -m cityflow.orchestration run-step clean_green --year 2024 --month 1
    python -m cityflow.orchestration stage-context --year 2024 --month 1
"""

from __future__ import annotations

import argparse
import shlex
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

from cityflow.config import TLC_SERVICES, get_settings

REPO_ROOT = Path(__file__).resolve().parents[2]
DAG_SERVICES = ("yellow", "green", "fhvhv")
LOAD_DATASETS = ("zones", "zone_hour", "weather_hourly", "subway_zone_hour", "runs")
# pull.sh accepts one dataset folder at a time (agg/<name>, ref/<name> or _runs).
# The interpreter that runs this module runs the Python steps too (no bare "python" on PATH).
PYTHON = sys.executable
PULL_SUBPATHS = ("agg/zone_hour", "agg/weather_hourly", "agg/subway_zone_hour", "_runs")
STATION_ZONE_FILE = "station_zone/station_zone.parquet"


class Step(NamedTuple):
    task_id: str
    command: list[str]


def _submit(module: str, *args: str) -> list[str]:
    return ["scripts/dataproc/submit.sh", module, *args]


def _chain(*commands: list[str]) -> list[str]:
    """Run commands one after another in bash; stop at the first failure."""
    return ["bash", "-euc", " && ".join(shlex.join(c) for c in commands)]


def service_steps(service: str, year: int, month: int) -> list[Step]:
    """Stage raw TLC, clean it and aggregate it for one service and month."""
    if service not in TLC_SERVICES:
        raise ValueError(f"unknown service {service!r}; choose from {sorted(TLC_SERVICES)}")
    ym = f"{year:04d}-{month:02d}"
    month_args = ["--service", service, "--year", str(year), "--month", str(month)]
    return [
        Step(f"stage_{service}", ["scripts/dataproc/stage_raw.sh", service, ym]),
        Step(f"clean_{service}", _submit("cityflow.batch.clean_trips", *month_args)),
        Step(f"aggregate_{service}", _submit("cityflow.batch.aggregate", *month_args)),
    ]


def context_steps(year: int, month: int) -> list[Step]:
    """Steps that run once per month: context data, joins, copy down, load."""
    date_args = ["--year", str(year), "--month", str(month)]
    return [
        Step(
            "stage_context",
            [PYTHON, "-m", "cityflow.orchestration", "stage-context", *date_args],
        ),
        Step("join_context", _submit("cityflow.context.join_context", *date_args)),
        Step(
            "pull_agg",
            _chain(*(["scripts/dataproc/pull.sh", p] for p in PULL_SUBPATHS)),
        ),
        Step(
            "load_postgres",
            _chain(*([PYTHON, "-m", "cityflow.db.load", d] for d in LOAD_DATASETS)),
        ),
    ]


def month_steps(service: str, year: int, month: int) -> list[Step]:
    """All steps for one service and month, in run order."""
    return service_steps(service, year, month) + context_steps(year, month)


def dag_steps(services: list[str] | tuple[str, ...], year: int, month: int) -> list[Step]:
    """Steps for several services; the once-per-month steps appear once, at the end."""
    steps: list[Step] = []
    for service in services:
        steps += service_steps(service, year, month)
    return steps + context_steps(year, month)


def context_stage_commands(
    year: int, month: int, raw_dir: Path, ref_dir: Path | None = None
) -> list[list[str]]:
    """stage_local.sh commands that put the month's MTA file, the year's weather file and
    (with `ref_dir`) the station-to-zone map in the lake. join_context needs all three."""
    mta = f"mta_ridership/{year:04d}-{month:02d}.csv"
    weather = f"weather/central_park_{year:04d}.csv"
    cmds = [
        ["scripts/dataproc/stage_local.sh", str(raw_dir / rel), f"raw/{rel}"]
        for rel in (mta, weather)
    ]
    if ref_dir is not None:
        cmds.append(
            [
                "scripts/dataproc/stage_local.sh",
                str(ref_dir / STATION_ZONE_FILE),
                "ref/station_zone/",
            ]
        )
    return cmds


def stage_context(year: int, month: int) -> int:
    """Download MTA ridership and weather, rebuild the reference tables (zones, station map,
    holidays) locally, then put the month's inputs for join_context in the Dataproc lake."""
    from cityflow.context.build_ref import main as build_ref_main
    from cityflow.ingest.__main__ import main as ingest_main

    settings = get_settings()
    raw_dir = settings.raw_dir
    ym = f"{year:04d}-{month:02d}"
    rc = ingest_main(
        ["--sources", "mta,weather", "--start", ym, "--end", ym, "--raw-dir", str(raw_dir)]
    )
    if rc != 0:
        return rc
    build_ref_main(["--data-dir", str(settings.data_dir)])
    for cmd in context_stage_commands(year, month, raw_dir, settings.data_dir / "ref"):
        rc = subprocess.run(cmd, cwd=REPO_ROOT, check=False).returncode
        if rc != 0:
            return rc
    return 0


def run_step(task_id: str, year: int, month: int) -> int:
    steps = dict(dag_steps(TLC_SERVICES, year, month))
    if task_id not in steps:
        raise SystemExit(f"unknown task {task_id!r}; choose from {sorted(steps)}")
    cmd = steps[task_id]
    print("run:", shlex.join(cmd), flush=True)
    return subprocess.run(cmd, cwd=REPO_ROOT, check=False).returncode


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m cityflow.orchestration", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run-step", help="run one pipeline step")
    run.add_argument("task_id")
    ctx = sub.add_parser("stage-context", help="download and stage MTA + weather")
    for sp in (run, ctx):
        sp.add_argument("--year", required=True, type=int)
        sp.add_argument("--month", required=True, type=int, choices=range(1, 13))
    args = p.parse_args(argv)
    if args.cmd == "run-step":
        return run_step(args.task_id, args.year, args.month)
    return stage_context(args.year, args.month)


if __name__ == "__main__":
    sys.exit(main())
