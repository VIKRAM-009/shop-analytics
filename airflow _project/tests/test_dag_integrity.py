"""
DAG integrity tests: every DAG imports cleanly and follows the project's rules.
Needs Airflow, so run them inside the container:

    docker compose run --rm airflow-cli bash -c "cd /opt/airflow && pytest tests -q"
"""

from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
EXPECTED = {"weather_ingest", "weather_transform", "weather_maintenance"}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"


def test_expected_dags_present(dagbag):
    assert EXPECTED <= set(dagbag.dag_ids)


@pytest.mark.parametrize("dag_id", sorted(EXPECTED))
def test_dag_conventions(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.tags and "weather" in dag.tags, "every DAG is tagged 'weather'"
    assert dag.doc_md, "every DAG has documentation"
    assert not dag.catchup, "catchup is off; use backfills explicitly"
    for t in dag.tasks:
        assert t.owner == "data-engineering", f"{t.task_id} has an owner"
        assert t.on_failure_callback, f"{t.task_id} sends an alert on failure"


def test_ingest_maps_over_cities_with_pool(dagbag):
    extract = dagbag.get_dag("weather_ingest").get_task("extract_city")
    assert extract.pool == "open_meteo_api"
    assert extract.retries >= 3


def test_transform_is_asset_triggered(dagbag):
    dag = dagbag.get_dag("weather_transform")
    assert type(dag.timetable).__name__ == "AssetTriggeredTimetable"
    assert "weather_raw_hourly" in repr(dag.timetable.asset_condition)


def test_report_runs_after_either_branch(dagbag):
    report = dagbag.get_dag("weather_transform").get_task("build_report")
    assert report.trigger_rule == "none_failed_min_one_success"
    assert {"alerts.notify", "alerts.no_alerts"} <= report.upstream_task_ids
