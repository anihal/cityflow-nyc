"""Monthly CityFlow pipeline: stage, clean and aggregate TLC trips on Dataproc, join context,
copy aggregates down and load them into PostgreSQL.

Each task runs `python -m cityflow.orchestration run-step <task_id>` with the year and month of
the run's logical date. The step commands live in `cityflow.orchestration`.
This file does no I/O at import time.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from cityflow.orchestration import DAG_SERVICES, REPO_ROOT, context_steps, service_steps

DATE_ARGS = "--year {{ logical_date.year }} --month {{ logical_date.month }}"


def _task(task_id: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"python -m cityflow.orchestration run-step {task_id} {DATE_ARGS}",
        cwd=str(REPO_ROOT),
    )


with DAG(
    "cityflow_monthly",
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2025, 6, 30),
    catchup=True,
    max_active_runs=1,
    # One task at a time: the Dataproc cluster is shared.
    max_active_tasks=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cityflow"],
) as dag:
    # Task ids do not depend on the date; the date comes from the template at run time.
    aggregates = []
    for service in DAG_SERVICES:
        stage, clean, aggregate = (_task(s.task_id) for s in service_steps(service, 2024, 1))
        stage >> clean >> aggregate
        aggregates.append(aggregate)

    stage_context, join_context, pull_agg, load_postgres = (
        _task(s.task_id) for s in context_steps(2024, 1)
    )
    stage_context >> join_context
    aggregates >> pull_agg
    join_context >> pull_agg >> load_postgres
