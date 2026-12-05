"""Checks for the retail DAG and the deployment files around it.

Run with ``make test-dags``: it needs Airflow, which lives in its own
virtualenv so it never has to agree on versions with dbt and the pipeline.
"""

import tomllib
from pathlib import Path

import pytest
import yaml
from airflow.dag_processing.dagbag import DagBag

AIRFLOW_DIR = Path(__file__).resolve().parents[1]
REPO = AIRFLOW_DIR.parents[1]
TABLES_TOML = REPO / "scenarios/01-retail-ecommerce/src/retail/config/tables.toml"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(AIRFLOW_DIR / "dags"), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["retail_daily"]  # parsed in memory: no Airflow database needed


def test_the_pipeline_runs_in_order(dag):
    upstream = {t.task_id: set(t.upstream_task_ids) for t in dag.tasks}
    assert upstream == {
        "replay_day": set(),
        "wait_for_lag": {"replay_day"},
        "extract_store": {"wait_for_lag"},
        "compact_clickstream": {"wait_for_lag"},
        "build_warehouse": {"extract_store", "compact_clickstream"},
    }


def test_one_simulated_day_at_a_time(dag):
    # days must be applied in order, and DuckDB allows one writer
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_a_finished_replay_skips_instead_of_failing(dag):
    replay = dag.get_task("replay_day")
    assert "--finished-exit-code 99" in replay.bash_command
    assert 99 in replay.skip_on_exit_code


def test_the_wait_covers_the_extraction_lag(dag):
    lag = tomllib.loads(TABLES_TOML.read_text())["defaults"]["lag_seconds"]
    seconds = int(dag.get_task("wait_for_lag").bash_command.split()[-1])
    assert seconds > lag


def test_the_database_password_is_never_in_a_command(dag):
    for task in dag.tasks:
        command = getattr(task, "bash_command", "")
        assert "postgresql://" not in command, task.task_id
    assert '"$RETAIL_DATABASE_URL"' in dag.get_task("extract_store").bash_command


def test_every_step_retries(dag):
    assert all(task.retries >= 1 for task in dag.tasks)


def test_the_deployment_sets_what_the_dag_reads():
    values = yaml.safe_load((AIRFLOW_DIR / "values.yaml").read_text())
    env = {item["name"] for item in values["env"]}
    dag_source = (AIRFLOW_DIR / "dags/retail_daily.py").read_text()
    for name in ("RETAIL_DATABASE_URL", "RETAIL_DATA_DIR", "RETAIL_SCHEDULE"):
        assert name in env and name in dag_source
    assert values["executor"] == "LocalExecutor"
    assert values["images"]["airflow"]["pullPolicy"] == "Never"  # loaded into kind, not pulled
    mount = values["volumeMounts"][0]["mountPath"]
    assert {"name": "RETAIL_DATA_DIR", "value": mount} in values["env"]


def test_the_cluster_shares_the_data_folder():
    cluster = yaml.safe_load((AIRFLOW_DIR / "kind-cluster.yaml").read_text())
    mounts = cluster["nodes"][0]["extraMounts"]
    values = yaml.safe_load((AIRFLOW_DIR / "values.yaml").read_text())
    assert mounts[0]["containerPath"] == values["volumes"][0]["hostPath"]["path"]
