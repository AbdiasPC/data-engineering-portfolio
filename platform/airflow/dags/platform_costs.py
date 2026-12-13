"""The platform: what it costs, once a day.

``collect_costs`` records the account's spend per AWS service (Cost Explorer,
before credits) and what each domain's Athena workgroup scanned, for the last
few days, into ``platform_costs`` in ``data_ops`` (``dataplat.costs``). Cost Explorer charges
$0.01 a call and finishes a day's numbers about a day late, so this runs daily
and collects each day again until it settles.

Off AWS (a folder lake, in CI or on a laptop) there's nothing to collect and
the task says so and succeeds.
"""

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

BIN = os.environ.get("RETAIL_BIN", "/opt/pipeline/bin")
DATA = os.environ.get("RETAIL_DATA_DIR", "/opt/retail/data")
LAKE_URL = os.environ.get("RETAIL_LAKE_URL", f"file://{DATA}/lake")
OPS_DATABASE = os.environ.get("RETAIL_OPS_DATABASE", "data_ops")
ON_S3 = LAKE_URL.startswith("s3://")
WORKGROUPS = ("retail",)  # one Athena workgroup per domain

with DAG(
    dag_id="platform_costs",
    description="Record the platform's AWS spend and Athena usage in data_ops",
    doc_md=__doc__,
    schedule="30 6 * * *",  # daily, after AWS has updated the day before
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["platform", "data-ops"],
) as dag:
    collect_costs = BashOperator(
        task_id="collect_costs",
        bash_command=(
            f"{BIN}/python -m dataplat.costs --lake {LAKE_URL} --days 3"
            + "".join(f" --workgroup {wg}" for wg in WORKGROUPS)
            + (f" --ops-database {OPS_DATABASE}" if ON_S3 else "")
        ),
    )
