"""Manual backfill: rebuild DWD and DWS for any date range, with the same quality gates.

Trigger with params, e.g. ``{"start": "2026-12-10", "end": "2026-12-13"}`` (end is
exclusive). Every job overwrites exactly the requested range, so running a backfill
twice, or over days that already exist, gives the same result as the daily runs.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, task

from pulse.alerting import airflow_failure_callback

START = "{{ params.start }}"
END = "{{ params.end }}"

with DAG(
    dag_id="pulse_backfill",
    description="Rebuild DWD/DWS for a date range (idempotent)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": airflow_failure_callback,
    },
    params={
        "start": Param("2026-12-10", type="string", format="date", description="inclusive"),
        "end": Param("2026-12-13", type="string", format="date", description="exclusive"),
    },
    tags=["pulse", "backfill"],
    doc_md=__doc__,
) as dag:

    # Quality gates never retry: a data problem does not fix itself on a second look.
    @task(retries=0)
    def dq(layer: str, start: str, end: str) -> str:
        """Gate: quality suite for every day in the range."""
        from datetime import date

        from pulse.quality.run import run_suite

        return run_suite(layer, date.fromisoformat(start), date.fromisoformat(end))

    build_dwd = BashOperator(
        task_id="build_dwd",
        bash_command=f"python -m pulse.jobs.build_dwd --start {START} --end {END}",
    )
    build_dws = BashOperator(
        task_id="build_dws",
        bash_command=f"python -m pulse.jobs.build_dws --start {START} --end {END}",
    )
    dq_dwd = dq.override(task_id="dq_dwd")("dwd", START, END)
    dq_dws = dq.override(task_id="dq_dws")("dws", START, END)

    build_dwd >> dq_dwd >> build_dws >> dq_dws
