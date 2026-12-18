import sys
from pathlib import Path

import pytest

from weather_bronze import weather_bronze
from weather_gold import weather_gold
from weather_silver import weather_silver

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dags():
    """Build each DAG straight from its file (no DagBag, so this also works on Windows)."""
    return {
        "bronze": weather_bronze(),
        "silver": weather_silver(),
        "gold": weather_gold(),
    }


def listened_assets(dag):
    """Names of the assets a DAG waits for."""
    return {key.name for key, _ in dag.timetable.asset_condition.iter_assets()}


def announced_assets(dag, task_id):
    """Names of the assets a task announces when it succeeds."""
    return {a.name for a in dag.get_task(task_id).outlets}


def test_dag_ids_and_tasks(dags):
    assert dags["bronze"].dag_id == "weather_bronze"
    assert dags["silver"].dag_id == "weather_silver"
    assert dags["gold"].dag_id == "weather_gold"
    assert [t.task_id for t in dags["bronze"].tasks] == ["bronze"]
    assert [t.task_id for t in dags["silver"].tasks] == ["silver"]
    assert [t.task_id for t in dags["gold"].tasks] == ["gold"]


def test_the_asset_chain_is_connected(dags):
    assert announced_assets(dags["bronze"], "bronze")  # must announce something at all
    assert announced_assets(dags["silver"], "silver")
    assert announced_assets(dags["bronze"], "bronze") == listened_assets(dags["silver"])
    assert announced_assets(dags["silver"], "silver") == listened_assets(dags["gold"])


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Airflow's DagBag needs Unix-only signals, so on native Windows it silently finds nothing",
)
def test_every_file_in_the_dags_folder_loads_without_errors():
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAGS_FOLDER), include_examples=False)
    assert bag.import_errors == {}
    assert len(bag.dags) == len(list(DAGS_FOLDER.glob("*.py")))  # every file produced a DAG