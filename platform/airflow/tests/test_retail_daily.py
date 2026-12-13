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
PIPELINE = {
    "replay_day", "wait_for_lag", "extract_store", "compact_clickstream",
    "load_bronze", "build_warehouse", "check_quality", "publish_silver_gold",
}  # fmt: skip


@pytest.fixture(scope="module")
def bag():
    bag = DagBag(dag_folder=str(AIRFLOW_DIR / "dags"), include_examples=False)
    assert bag.import_errors == {}
    return bag  # parsed in memory: no Airflow database needed


@pytest.fixture(scope="module")
def dag(bag):
    return bag.dags["retail_daily"]


def test_the_pipeline_runs_in_order(dag):
    upstream = {t.task_id: set(t.upstream_task_ids) for t in dag.tasks}
    assert upstream == {
        "replay_day": set(),
        "wait_for_lag": {"replay_day"},
        "extract_store": {"wait_for_lag"},
        "compact_clickstream": {"wait_for_lag"},
        "load_bronze": {"extract_store"},
        "build_warehouse": {"load_bronze", "compact_clickstream"},
        "check_quality": {"build_warehouse"},
        "publish_silver_gold": {"check_quality"},
        "monitor": PIPELINE,
        "fail_if_a_task_failed": PIPELINE | {"monitor"},
        "heartbeat": PIPELINE | {"monitor"},
    }


def test_gold_is_published_only_from_the_tested_warehouse(dag):
    publish = dag.get_task("publish_silver_gold")
    # after every dbt test, then the freshness and reconciliation checks
    assert publish.upstream_task_ids == {"check_quality"}
    assert dag.get_task("check_quality").upstream_task_ids == {"build_warehouse"}
    assert "retail.publish" in publish.bash_command
    assert "--catalog-database" not in publish.bash_command  # folder lake: no Glue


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
    assert all(task.retries >= 1 for task in dag.tasks if task.task_id != "fail_if_a_task_failed")


def test_the_monitor_runs_after_everything_even_a_failure(dag):
    monitor = dag.get_task("monitor")
    assert monitor.trigger_rule == "all_done"
    assert "retail.ops summarize" in monitor.bash_command
    assert '--execution-id "$AIRFLOW_CTX_DAG_RUN_ID" --fail-on-failure' in monitor.bash_command
    assert "--ops-database" not in monitor.bash_command  # folder lake: no Glue


def test_a_failed_task_fails_the_run_even_when_the_monitor_succeeds(dag):
    watcher = dag.get_task("fail_if_a_task_failed")
    assert watcher.trigger_rule == "one_failed" and watcher.retries == 0
    leaves = {t.task_id for t in dag.tasks if not t.downstream_task_ids}
    assert leaves == {"fail_if_a_task_failed", "heartbeat"}


def test_a_failed_run_sends_an_alert_before_failing(dag):
    command = dag.get_task("fail_if_a_task_failed").bash_command
    alert, rest = command.split("; ", 1)
    assert alert.endswith('dataplat.alerts failed --run-id "$AIRFLOW_CTX_DAG_RUN_ID"')
    assert rest.endswith("exit 1")  # the run fails even if the alert couldn't be sent


def test_only_a_run_with_no_failure_counts_as_a_heartbeat(dag):
    beat = dag.get_task("heartbeat")
    assert beat.trigger_rule == "none_failed"  # a finished replay's skipped run counts
    assert beat.upstream_task_ids == PIPELINE | {"monitor"}
    assert "dataplat.alerts heartbeat" in beat.bash_command


def test_dbt_is_recorded_whether_the_build_passed_or_not(dag):
    command = dag.get_task("build_warehouse").bash_command
    assert command.startswith("rm -f /tmp/dbt/target/run_results.json")  # never last run's
    build, record = command.split("; status=$?; ")
    assert "dbt build" in build
    assert "retail.ops record-dbt" in record and record.endswith(
        "--exit-code $status; exit $status"
    )
    assert dag.get_task("build_warehouse").env["DBT_TARGET_PATH"] == "/tmp/dbt/target"


def test_quality_is_checked_against_the_truth_ledger(dag):
    command = dag.get_task("check_quality").bash_command
    assert "retail.quality" in command
    assert "--ledger-dir /opt/retail/data/ledger" in command
    assert "--warehouse /opt/retail/data/warehouse/retail.duckdb" in command


def test_costs_are_collected_once_a_day(bag):
    costs = bag.dags["platform_costs"]
    assert [t.task_id for t in costs.tasks] == ["collect_costs"]
    assert costs.catchup is False
    command = costs.get_task("collect_costs").bash_command
    assert "dataplat.costs" in command and "--days 3" in command
    assert "--workgroup retail" in command
    assert "--ops-database" not in command  # folder lake: nothing to collect, no Glue


COMPOSE = REPO / "platform/runtime/compose.yaml"


def test_the_runtime_sets_what_the_dag_reads():
    compose = yaml.safe_load(COMPOSE.read_text())
    scheduler = compose["services"]["airflow-scheduler"]
    env = scheduler["environment"]
    dag_source = (AIRFLOW_DIR / "dags/retail_daily.py").read_text()
    for name in (
        "RETAIL_DATABASE_URL", "RETAIL_DATABASE_SECRET_ARN", "RETAIL_DATA_DIR",
        "RETAIL_SCHEDULE", "RETAIL_LAKE_URL", "RETAIL_STATE_URL",
    ):  # fmt: skip
        assert name in env and name in dag_source, name
    assert "RETAIL_DATABASE_HOST" in env  # read by dataplat.awscreds database-url
    # read by dataplat.alerts, in the heartbeat and failure tasks
    assert {"RETAIL_ALERTS_TOPIC_ARN", "RETAIL_METRICS_NAMESPACE"} <= set(env)
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"
    # the data folder is mounted where the DAG looks for it
    assert f"../../data:{env['RETAIL_DATA_DIR']}" in scheduler["volumes"]


def test_the_runtime_listens_on_the_machine_only():
    compose = yaml.safe_load(COMPOSE.read_text())
    for name, service in compose["services"].items():
        for port in service.get("ports", []):
            assert port.startswith("127.0.0.1:"), (name, port)


def test_every_airflow_service_runs_the_same_image():
    services = yaml.safe_load(COMPOSE.read_text())["services"]
    airflow = [s for n, s in services.items() if n.startswith("airflow-") and n != "airflow-db"]
    images = {s["image"] for s in airflow}
    assert len(images) == 1


def test_on_aws_tasks_read_the_store_password_when_they_start(monkeypatch):
    """RDS rotates the store's password: the two tasks that use the store load
    the current one from Secrets Manager, and a failed read fails the task."""
    arn = "arn:aws:secretsmanager:us-east-2:123456789012:secret:rds!db-1"
    monkeypatch.setenv("RETAIL_DATABASE_SECRET_ARN", arn)
    bag = DagBag(dag_folder=str(AIRFLOW_DIR / "dags"), include_examples=False)
    dag = bag.dags["retail_daily"]
    for task_id in ("replay_day", "extract_store"):
        command = dag.get_task(task_id).bash_command
        assert command.startswith(
            'RETAIL_DATABASE_URL="$(/opt/pipeline/bin/python -m dataplat.awscreds database-url)"'
            " && export RETAIL_DATABASE_URL && "
        ), task_id
    assert "dataplat.awscreds" not in dag.get_task("load_bronze").bash_command


def test_a_local_store_url_is_used_as_is(dag):
    assert "dataplat.awscreds" not in dag.get_task("extract_store").bash_command


def test_the_lake_and_state_default_to_folders(dag):
    assert "--lake file:///opt/retail/data/lake" in dag.get_task("extract_store").bash_command
    assert "--state file:///opt/retail/data/state" in dag.get_task("extract_store").bash_command
    env = dag.get_task("build_warehouse").env
    assert env["DBT_TARGET"] == "local"
    assert env["LAKE_PATH"] == "/opt/retail/data/lake"


def test_the_same_dag_runs_on_s3(monkeypatch):
    """With RETAIL_LAKE_URL and RETAIL_STATE_URL set (Floci or AWS), every task
    points at S3 and DynamoDB, and dbt switches to its s3 target."""
    monkeypatch.setenv("RETAIL_LAKE_URL", "s3://retail-lake")
    monkeypatch.setenv("RETAIL_STATE_URL", "dynamodb://etl_control")
    bag = DagBag(dag_folder=str(AIRFLOW_DIR / "dags"), include_examples=False)
    dag = bag.dags["retail_daily"]
    assert "--lake s3://retail-lake --state dynamodb://etl_control" in (
        dag.get_task("extract_store").bash_command
    )
    assert "--lake s3://retail-lake" in dag.get_task("compact_clickstream").bash_command
    env = dag.get_task("build_warehouse").env
    assert env["DBT_TARGET"] == "s3" and env["LAKE_PATH"] == "s3://retail-lake"


def test_on_an_s3_lake_dbt_gets_keys_and_gold_is_cataloged(monkeypatch):
    """DuckDB reads S3 only with keys: the dbt task loads the session's first."""
    monkeypatch.setenv("RETAIL_LAKE_URL", "s3://retail-lake-123456789012-us-east-2")
    monkeypatch.setenv("RETAIL_STATE_URL", "dynamodb://etl_control")
    bag = DagBag(dag_folder=str(AIRFLOW_DIR / "dags"), include_examples=False)
    dag = bag.dags["retail_daily"]
    build = dag.get_task("build_warehouse")
    assert 'eval "$(' in build.bash_command and "dataplat.awscreds" in build.bash_command
    assert build.env["DBT_TARGET"] == "s3"
    assert "--catalog-database retail_lake" in dag.get_task("publish_silver_gold").bash_command
    assert "--ops-database data_ops" in dag.get_task("monitor").bash_command


def test_a_local_lake_needs_no_keys(dag):
    assert "dataplat.awscreds" not in dag.get_task("build_warehouse").bash_command


def test_every_source_lands_in_the_lakes_raw_zone_first(dag):
    replay = dag.get_task("replay_day").bash_command
    assert "--clickstream-lake file:///opt/retail/data/lake" in replay
    compact = dag.get_task("compact_clickstream").bash_command
    assert "--raw file:///opt/retail/data/lake/raw/clickstream" in compact
    assert (
        "retail.load_bronze --lake file:///opt/retail/data/lake"
        in dag.get_task("load_bronze").bash_command
    )
