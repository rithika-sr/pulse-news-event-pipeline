"""Hourly: freshness SLA monitor and a provisional rebuild of today's DWD.

The provisional DWD keeps today's detail table at most an hour behind ODS for ad hoc
queries. The daily DAG rebuilds the day again once late data has arrived.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

from pulse.alerting import airflow_failure_callback

# run_after rather than ds: manual runs in Airflow 3 have no logical date.
TODAY = "{{ dag_run.run_after.strftime('%Y-%m-%d') }}"

default_args = {
    "owner": "data-platform",
    "retries": 0,
    "on_failure_callback": airflow_failure_callback,
}

with DAG(
    dag_id="pulse_hourly",
    description="Freshness SLA monitor and provisional DWD for today",
    schedule="5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=50),
    default_args=default_args,
    tags=["pulse", "monitoring"],
    doc_md=__doc__,
) as dag:

    @task
    def check_freshness() -> None:
        """Fails (and alerts) when the newest ODS event is older than the SLA."""
        from pulse.quality.freshness import check_freshness as run_check

        run_check()

    # Independent of the freshness result: stale data is still worth processing.
    BashOperator(
        task_id="build_dwd_today",
        bash_command=f"python -m pulse.jobs.build_dwd --start {TODAY}",
    )
    check_freshness()
