"""Retail e-commerce: one simulated day, end to end.

Each run of this DAG moves the retail simulation forward one day and carries
that day through every layer of the lake (raw, bronze, silver, gold):

    replay_day -> wait_for_lag -> extract_store -> load_bronze -> build_warehouse
                                -> compact_clickstream ------->   -> check_quality
                                                                 -> publish_silver_gold
                                                                 -> monitor

* ``replay_day`` writes the day's orders, status changes, reviews and price
  changes into the store database, and lands the day's web events in the
  lake's raw zone. When the replay window is finished it exits with code 99
  and the run is marked skipped instead of failed.
* ``wait_for_lag`` waits out the extraction's safety lag, so rows written at
  the very end of the replay are part of this run's extraction.
* ``extract_store`` lands store changes since the last watermark in raw, as
  untouched JSON Lines; ``load_bronze`` types them into bronze Parquet.
* ``compact_clickstream`` turns the raw web events into bronze Parquet, in
  parallel with the store's branch.
* ``build_warehouse`` builds and tests silver and gold with dbt; every test's
  result goes to the data quality table (``retail_test_results``).
* ``check_quality`` checks gold against the outside world for the day just
  replayed (``retail.quality``): every gold table has reached it (freshness),
  and the day's orders, GMV and payments equal the truth ledger's
  (reconciliation). Its results go to the same table.
* ``publish_silver_gold`` copies the silver and gold tables to the lake as
  Parquet and, on S3, updates their tables in the Glue catalog, so Athena and
  the dashboards on it see the new day. It runs only after every dbt test and
  every quality check has passed.
* ``monitor`` runs whatever happened before it: it rolls the steps every task
  recorded (``retail.ops``) up into the run's rows in ``retail_executions``
  (in ``data_ops``, the Glue database shared by every project's monitoring),
  and fails if any table failed. ``fail_if_a_task_failed`` sends an alert and
  makes the run fail when any task failed, including one that failed without
  getting to record it (killed, out of memory): Airflow judges a run by its
  last tasks, and ``monitor`` alone could succeed.
* ``heartbeat`` counts a run that finished with no failed task (``dataplat.alerts``).
  On AWS, an alarm emails when no run has counted for three hours: a stuck
  scheduler or a stopped VM sends nothing, so silence is the signal.

Every step is safe to retry: a replay day is applied once, all or nothing;
web event files are rewritten byte for byte; the extraction commits its
watermark only after its raw manifest; bronze loads each landed run once;
dbt rebuilds tables from bronze; publishing overwrites each table's one file.

The paths and connection come from environment variables, so the same DAG
runs on the runtime VM (platform/runtime), in CI and in local tests.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.task.trigger_rule import TriggerRule

FINISHED = 99  # retail.replay --finished-exit-code: the replay window is over

BIN = os.environ.get("RETAIL_BIN", "/opt/pipeline/bin")  # the pipeline's own virtualenv
DATA = os.environ.get("RETAIL_DATA_DIR", "/opt/retail/data")
DBT_DIR = os.environ.get("RETAIL_DBT_DIR", "/opt/retail/dbt")
SCALE = os.environ.get("RETAIL_CLICKSTREAM_SCALE", "0.1")
LAG_SECONDS = int(os.environ.get("RETAIL_LAG_SECONDS", "30"))  # = lag_seconds in tables.toml
SCHEDULE = os.environ.get("RETAIL_SCHEDULE", "@hourly")  # one simulated day per hour
# The lake and the extraction state: folders by default, or S3 and DynamoDB
# (Floci now, AWS later) when these are set, e.g. s3://retail-lake and
# dynamodb://etl_control. Terraform creates those; the DAG only uses them.
LAKE_URL = os.environ.get("RETAIL_LAKE_URL", f"file://{DATA}/lake")
STATE_URL = os.environ.get("RETAIL_STATE_URL", f"file://{DATA}/state")
ON_S3 = LAKE_URL.startswith("s3://")
CATALOG = os.environ.get("RETAIL_CATALOG_DATABASE", "retail_lake")  # Glue, S3 lakes only
OPS_DATABASE = os.environ.get("RETAIL_OPS_DATABASE", "data_ops")  # every project's monitoring
# DuckDB (dbt) reads S3 with keys only: on an S3 lake the task loads the current
# session's short-lived keys into its own environment first. boto3 steps read
# the session (AWS_PROFILE) directly.
LOAD_KEYS = f'eval "$({BIN}/python -m dataplat.awscreds)" && ' if ON_S3 else ""

DBT_TARGET = "/tmp/dbt/target"  # dbt's build artifacts, not in the (read-only) project folder

# The connection string is read by the shell at run time, never rendered into
# the task's command, so the password doesn't show up in the Airflow UI.
DB = '"$RETAIL_DATABASE_URL"'
# On AWS the store's password is kept by RDS in Secrets Manager, which rotates
# it: the tasks that use the store read the current one when they start. (A
# plain assignment, not `export X=$(...)`, so a failed read fails the task.)
STORE_SECRET = os.environ.get("RETAIL_DATABASE_SECRET_ARN")
LOAD_STORE_URL = (
    f'RETAIL_DATABASE_URL="$({BIN}/python -m dataplat.awscreds database-url)"'
    " && export RETAIL_DATABASE_URL && "
    if STORE_SECRET
    else ""
)

with DAG(
    dag_id="retail_daily",
    description="Replay one simulated day, ingest it and rebuild the retail warehouse",
    doc_md=__doc__,
    schedule=SCHEDULE,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # days must be applied in order; DuckDB has one writer
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["retail", "scenario-01"],
) as dag:
    replay_day = BashOperator(
        task_id="replay_day",
        bash_command=(
            f"{LOAD_STORE_URL}{BIN}/python -m retail.replay --days 1"
            f" --olist-dir {DATA}/olist --ledger-dir {DATA}/ledger --database-url {DB}"
            f" --clickstream-lake {LAKE_URL} --clickstream-scale {SCALE}"
            f" --finished-exit-code {FINISHED}"
        ),
        skip_on_exit_code=FINISHED,
    )

    wait_for_lag = BashOperator(
        task_id="wait_for_lag",
        bash_command=f"sleep {LAG_SECONDS + 5}",
    )

    extract_store = BashOperator(
        task_id="extract_store",
        bash_command=(
            f"{LOAD_STORE_URL}{BIN}/python -m retail.extract --database-url {DB}"
            f" --lake {LAKE_URL} --state {STATE_URL}"
        ),
    )

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command=f"{BIN}/python -m retail.load_bronze --lake {LAKE_URL}",
    )

    compact_clickstream = BashOperator(
        task_id="compact_clickstream",
        bash_command=(
            f"{BIN}/python -m retail.compact --raw {LAKE_URL}/raw/clickstream --lake {LAKE_URL}"
        ),
    )

    # dbt's models and seeds are recorded for the monitor whether the build passed or not
    build_warehouse = BashOperator(
        task_id="build_warehouse",
        bash_command=(
            f"rm -f {DBT_TARGET}/run_results.json && mkdir -p {DATA}/warehouse && {LOAD_KEYS}"
            f"{BIN}/dbt build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}; status=$?; "
            f"{BIN}/python -m retail.ops record-dbt --lake {LAKE_URL}"
            f" --run-results {DBT_TARGET}/run_results.json --manifest {DBT_TARGET}/manifest.json"
            f" --warehouse {DATA}/warehouse/retail.duckdb --exit-code $status; exit $status"
        ),
        env={
            "DBT_TARGET": "s3" if ON_S3 else "local",
            "LAKE_PATH": LAKE_URL if ON_S3 else LAKE_URL.removeprefix("file://"),
            "WAREHOUSE_PATH": f"{DATA}/warehouse/retail.duckdb",
            # dbt writes its build artifacts here, not into the (read-only) project folder
            "DBT_TARGET_PATH": DBT_TARGET,
            "DBT_LOG_PATH": "/tmp/dbt/logs",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        append_env=True,
    )

    check_quality = BashOperator(
        task_id="check_quality",
        bash_command=(
            f"{BIN}/python -m retail.quality --warehouse {DATA}/warehouse/retail.duckdb"
            f" --ledger-dir {DATA}/ledger --lake {LAKE_URL}"
        ),
    )

    publish_silver_gold = BashOperator(
        task_id="publish_silver_gold",
        bash_command=(
            f"{BIN}/python -m retail.publish --warehouse {DATA}/warehouse/retail.duckdb"
            f" --lake {LAKE_URL}" + (f" --catalog-database {CATALOG}" if ON_S3 else "")
        ),
    )

    monitor = BashOperator(
        task_id="monitor",
        bash_command=(
            f"{BIN}/python -m retail.ops summarize --lake {LAKE_URL}"
            ' --execution-id "$AIRFLOW_CTX_DAG_RUN_ID" --fail-on-failure'
            + (f" --ops-database {OPS_DATABASE}" if ON_S3 else "")
        ),
        trigger_rule=TriggerRule.ALL_DONE,  # after a failure too: that's when it matters
    )

    # On AWS the alerts go to an SNS topic and a CloudWatch metric (write-env.sh
    # sets RETAIL_ALERTS_TOPIC_ARN and RETAIL_METRICS_NAMESPACE); elsewhere
    # dataplat.alerts only prints what it would have sent.
    fail_if_a_task_failed = BashOperator(
        task_id="fail_if_a_task_failed",
        bash_command=(
            f'{BIN}/python -m dataplat.alerts failed --run-id "$AIRFLOW_CTX_DAG_RUN_ID"; '
            "echo 'a task failed: see its log and the executions table'; exit 1"
        ),
        trigger_rule=TriggerRule.ONE_FAILED,  # skipped when nothing failed
        retries=0,
    )

    heartbeat = BashOperator(
        task_id="heartbeat",
        bash_command=f"{BIN}/python -m dataplat.alerts heartbeat",
        trigger_rule=TriggerRule.NONE_FAILED,  # a skipped run (replay over) still counts
    )

    pipeline = [replay_day, wait_for_lag, extract_store, compact_clickstream, load_bronze,
                build_warehouse, check_quality, publish_silver_gold]  # fmt: skip
    replay_day >> wait_for_lag >> [extract_store, compact_clickstream]
    extract_store >> load_bronze
    [load_bronze, compact_clickstream] >> build_warehouse >> check_quality >> publish_silver_gold
    pipeline >> monitor
    [*pipeline, monitor] >> fail_if_a_task_failed
    [*pipeline, monitor] >> heartbeat
