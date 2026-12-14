"""Daily batch: finalize yesterday's DWD and DWS, check quality, maintain tables.

Runs at 03:15 UTC, after the 2-hour late-arrival window for the previous day has closed,
so the day it builds is final. Each step is a gate: a failed quality check stops the
DAG before bad data reaches the next layer.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

from pulse.alerting import airflow_failure_callback

# Airflow 3 manual runs have no logical date (so no `ds`); run_after is always set and
# equals the scheduled time for cron runs.
NEXT_DAY = "{{ dag_run.run_after.strftime('%Y-%m-%d') }}"
DAY = "{{ macros.ds_add(dag_run.run_after.strftime('%Y-%m-%d'), -1) }}"

default_args = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": airflow_failure_callback,
}

with DAG(
    dag_id="pulse_daily",
    description="Finalize DWD/DWS for the previous day with quality gates",
    schedule="15 3 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["pulse", "batch"],
    doc_md=__doc__,
) as dag:

    build_dwd = BashOperator(
        task_id="build_dwd",
        bash_command=f"python -m pulse.jobs.build_dwd --start {DAY} --end {NEXT_DAY}",
    )

    # Quality gates never retry: a data problem does not fix itself on a second look.
    @task(retries=0)
    def dq_dwd(day: str) -> str:
        """Gate: DWD quality suite for the day."""
        from datetime import date, timedelta

        from pulse.quality.run import run_suite

        d = date.fromisoformat(day)
        return run_suite("dwd", d, d + timedelta(days=1))

    build_dws = BashOperator(
        task_id="build_dws",
        bash_command=f"python -m pulse.jobs.build_dws --start {DAY} --end {NEXT_DAY}",
    )

    @task(retries=0)
    def dq_dws(day: str) -> str:
        """Gate: DWS quality suite (includes reconciliation against DWD)."""
        from datetime import date, timedelta

        from pulse.quality.run import run_suite

        d = date.fromisoformat(day)
        return run_suite("dws", d, d + timedelta(days=1))

    maintenance = BashOperator(
        task_id="maintain_tables",
        bash_command=f"python -m pulse.jobs.maintenance --start {DAY} --end {NEXT_DAY}",
        # Maintenance failing should alert but never block tomorrow's data.
        retries=0,
    )

    build_dwd >> dq_dwd(DAY) >> build_dws >> dq_dws(DAY) >> maintenance
