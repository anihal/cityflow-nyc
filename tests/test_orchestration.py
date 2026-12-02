import importlib.util
import socket
import subprocess
import sys
import types
from pathlib import Path

import pytest

from cityflow import orchestration
from cityflow.orchestration import dag_steps, month_steps

REPO = Path(__file__).resolve().parents[1]


def test_month_steps_order():
    ids = [task_id for task_id, _ in month_steps("green", 2024, 1)]
    assert ids == [
        "stage_green",
        "clean_green",
        "aggregate_green",
        "stage_context",
        "join_context",
        "pull_agg",
        "load_postgres",
    ]
    assert ids.index("stage_green") < ids.index("clean_green") < ids.index("aggregate_green")
    assert ids[-1] == "load_postgres"


def test_month_steps_commands():
    steps = dict(month_steps("green", 2024, 1))
    assert steps["clean_green"] == [
        "scripts/dataproc/submit.sh",
        "cityflow.batch.clean_trips",
        "--service",
        "green",
        "--year",
        "2024",
        "--month",
        "1",
    ]
    assert steps["stage_green"] == ["scripts/dataproc/stage_raw.sh", "green", "2024-01"]
    assert steps["aggregate_green"][:2] == [
        "scripts/dataproc/submit.sh",
        "cityflow.batch.aggregate",
    ]
    assert steps["join_context"] == [
        "scripts/dataproc/submit.sh",
        "cityflow.context.join_context",
        "--year",
        "2024",
        "--month",
        "1",
    ]
    assert steps["stage_context"] == [
        sys.executable,
        "-m",
        "cityflow.orchestration",
        "stage-context",
        "--year",
        "2024",
        "--month",
        "1",
    ]


def test_dag_steps_has_context_steps_once():
    ids = [task_id for task_id, _ in dag_steps(["yellow", "green", "fhvhv"], 2025, 6)]
    assert ids.count("stage_context") == 1
    assert ids.count("load_postgres") == 1
    assert ids[-1] == "load_postgres"
    assert {"stage_yellow", "clean_green", "aggregate_fhvhv"} <= set(ids)


def test_context_stage_commands():
    cmds = orchestration.context_stage_commands(2025, 3, Path("data/raw"))
    assert cmds == [
        [
            "scripts/dataproc/stage_local.sh",
            "data/raw/mta_ridership/2025-03.csv",
            "raw/mta_ridership/2025-03.csv",
        ],
        [
            "scripts/dataproc/stage_local.sh",
            "data/raw/weather/central_park_2025.csv",
            "raw/weather/central_park_2025.csv",
        ],
    ]


def test_context_stage_commands_include_station_map():
    cmds = orchestration.context_stage_commands(2025, 3, Path("data/raw"), Path("data/ref"))
    assert cmds[-1] == [
        "scripts/dataproc/stage_local.sh",
        "data/ref/station_zone/station_zone.parquet",
        "ref/station_zone/",
    ]


def test_pull_subpaths_are_accepted_by_pull_sh():
    import re

    script = Path("scripts/dataproc/pull.sh").read_text()
    assert "^(agg|ref)/" in script  # pull.sh takes one dataset folder at a time
    for sub in orchestration.PULL_SUBPATHS:
        assert re.fullmatch(r"(agg|ref)/[A-Za-z0-9_./=-]+|_runs(/[A-Za-z0-9_.=-]+)?", sub), sub


def test_load_datasets_exist_in_loader():
    from cityflow.db.load import DATASETS

    assert set(orchestration.LOAD_DATASETS) <= set(DATASETS)


def test_run_step_runs_matching_command(monkeypatch):
    calls = []

    def fake_run(cmd, cwd=None, check=False):
        calls.append((cmd, cwd))
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(orchestration.subprocess, "run", fake_run)
    rc = orchestration.main(["run-step", "clean_yellow", "--year", "2024", "--month", "2"])
    assert rc == 0
    assert calls[0][0] == dict(month_steps("yellow", 2024, 2))["clean_yellow"]


def test_run_step_unknown_task_fails():
    with pytest.raises(SystemExit):
        orchestration.main(["run-step", "nope", "--year", "2024", "--month", "1"])


def _fake_airflow(created: list) -> dict[str, types.ModuleType]:
    class DAG:
        def __init__(self, dag_id, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    class BashOperator:
        def __init__(self, task_id, bash_command, **kwargs):
            self.task_id = task_id
            self.bash_command = bash_command
            self.kwargs = kwargs
            self.upstream = []
            created.append(self)

        def __rshift__(self, other):
            for o in other if isinstance(other, list) else [other]:
                o.upstream.append(self)
            return other

        def __rrshift__(self, other):
            for o in other if isinstance(other, list) else [other]:
                self.upstream.append(o)
            return self

    airflow = types.ModuleType("airflow")
    airflow.DAG = DAG
    operators = types.ModuleType("airflow.operators")
    bash = types.ModuleType("airflow.operators.bash")
    bash.BashOperator = BashOperator
    return {"airflow": airflow, "airflow.operators": operators, "airflow.operators.bash": bash}


def test_dag_file_has_no_top_level_io(monkeypatch):
    created: list = []
    for name, mod in _fake_airflow(created).items():
        monkeypatch.setitem(sys.modules, name, mod)

    def no_io(*args, **kwargs):
        raise AssertionError("DAG file does I/O at import time")

    monkeypatch.setattr(subprocess, "run", no_io)
    monkeypatch.setattr(subprocess, "Popen", no_io)
    monkeypatch.setattr(socket, "create_connection", no_io)

    spec = importlib.util.spec_from_file_location(
        "cityflow_monthly", REPO / "dags/cityflow_monthly.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    dag = module.dag
    assert dag.dag_id == "cityflow_monthly"
    assert dag.kwargs["schedule"] == "@monthly"
    assert dag.kwargs["catchup"] is True
    assert dag.kwargs["max_active_runs"] == 1
    assert dag.kwargs["default_args"]["retries"] == 2
    ids = {t.task_id for t in created}
    assert ids == {t for t, _ in dag_steps(["yellow", "green", "fhvhv"], 2024, 1)}
    by_id = {t.task_id: t for t in created}
    assert "{{ logical_date.year }}" in by_id["clean_green"].bash_command
    assert by_id["stage_green"] in by_id["clean_green"].upstream
    assert by_id["pull_agg"] in by_id["load_postgres"].upstream
