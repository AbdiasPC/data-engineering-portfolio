"""Retail e-commerce: one simulated day, end to end.

Each run of this DAG moves the retail simulation forward one day and carries
that day through the whole pipeline:

    replay_day -> wait_for_lag -> extract_store      -> build_warehouse
                                -> compact_clickstream ->

* ``replay_day`` writes the day's orders, status changes, reviews and price
  changes into the store database, and the day's web events into raw files.
  When the replay window is finished it exits with code 99 and the run is
  marked skipped instead of failed.
* ``wait_for_lag`` waits out the extraction's safety lag, so rows written at
  the very end of the replay are part of this run's extraction.
* ``extract_store`` copies store changes since the last watermark into the
  bronze layer; ``compact_clickstream`` turns raw event files into bronze
  Parquet. They don't depend on each other, so they run in parallel.
* ``build_warehouse`` builds and tests silver and gold with dbt.

Every step is safe to retry: a replay day is applied once, all or nothing;
clickstream files are rewritten byte for byte; the extraction commits its
watermark only after its manifest; dbt rebuilds tables from bronze.

The paths and connection come from environment variables, so the same DAG
runs in the kind cluster and in local tests.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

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

# The connection string is read by the shell at run time, never rendered into
# the task's command, so the password doesn't show up in the Airflow UI.
DB = '"$RETAIL_DATABASE_URL"'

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
            f"{BIN}/python -m retail.replay --days 1"
            f" --olist-dir {DATA}/olist --ledger-dir {DATA}/ledger --database-url {DB}"
            f" --clickstream-dir {DATA}/raw/clickstream --clickstream-scale {SCALE}"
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
            f"{BIN}/python -m retail.extract --database-url {DB}"
            f" --lake {LAKE_URL} --state {STATE_URL}"
        ),
    )

    compact_clickstream = BashOperator(
        task_id="compact_clickstream",
        bash_command=(
            f"{BIN}/python -m retail.compact --raw file://{DATA}/raw/clickstream --lake {LAKE_URL}"
        ),
    )

    build_warehouse = BashOperator(
        task_id="build_warehouse",
        bash_command=(
            f"mkdir -p {DATA}/warehouse && "
            f"{BIN}/dbt build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"
        ),
        env={
            "DBT_TARGET": "s3" if ON_S3 else "local",
            "LAKE_PATH": LAKE_URL if ON_S3 else LAKE_URL.removeprefix("file://"),
            "WAREHOUSE_PATH": f"{DATA}/warehouse/retail.duckdb",
            # dbt writes its build artifacts here, not into the (read-only) project folder
            "DBT_TARGET_PATH": "/tmp/dbt/target",
            "DBT_LOG_PATH": "/tmp/dbt/logs",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        },
        append_env=True,
    )

    replay_day >> wait_for_lag >> [extract_store, compact_clickstream] >> build_warehouse
