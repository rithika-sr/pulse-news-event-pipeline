"""DAG integrity tests. Run in CI's airflow job (needs apache-airflow installed)."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == {"pulse_daily", "pulse_hourly", "pulse_backfill"}


def test_daily_dag_is_gated_in_order(dagbag):
    dag = dagbag.get_dag("pulse_daily")
    order = ["build_dwd", "dq_dwd", "build_dws", "dq_dws", "maintain_tables"]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_backfill_has_date_params(dagbag):
    dag = dagbag.get_dag("pulse_backfill")
    assert {"start", "end"} <= set(dag.params.keys())
    assert dag.schedule is None or str(dag.timetable.summary) in ("None", "")


def test_every_task_alerts_on_failure(dagbag):
    for dag in dagbag.dags.values():
        for t in dag.tasks:
            assert t.on_failure_callback, f"{dag.dag_id}.{t.task_id} has no failure callback"


def test_quality_gates_do_not_retry(dagbag):
    for dag in dagbag.dags.values():
        for t in dag.tasks:
            if t.task_id.startswith("dq_"):
                assert t.retries == 0, f"{dag.dag_id}.{t.task_id} retries a data failure"
