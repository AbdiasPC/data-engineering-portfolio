"""Run SQL on Athena, in the project's workgroup, and print the result.

The workgroup (created by Terraform) decides where results go and caps how
much data one query may scan, so this needs no S3 settings of its own.

    python -m dataplat.athena --workgroup retail --database retail_lake \\
        "SELECT round(sum(gmv), 2) AS gmv FROM fact_order_items"

``make athena-check ON_AWS=1`` runs the reconciliation query below: the same
totals the local warehouse gives, computed by Athena from the published
Parquet files.
"""

import argparse
import time

import boto3

CHECK_SQL = """
SELECT
  (SELECT round(sum(gmv), 2) FROM fact_order_items) AS gmv,
  (SELECT round(sum(net_revenue), 2) FROM fact_order_items) AS net_revenue,
  (SELECT count(*) FROM fact_order_fulfillment) AS orders,
  (SELECT round(avg(CASE WHEN NOT is_late THEN 1.0 ELSE 0 END), 4)
     FROM fact_order_fulfillment WHERE is_late IS NOT NULL) AS on_time_share,
  (SELECT count(*) FROM fact_sessions) AS sessions
"""

_FINISHED = {"SUCCEEDED", "FAILED", "CANCELLED"}


def run_query(sql: str, workgroup: str, database: str, athena=None, poll_seconds: float = 1.0):
    """Run one query and return (column names, rows, bytes scanned)."""
    athena = athena or boto3.client("athena")
    query_id = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )["QueryExecutionId"]
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in _FINISHED:
            break
        time.sleep(poll_seconds)
    if state != "SUCCEEDED":
        reason = execution["Status"].get("StateChangeReason", "no reason given")
        raise RuntimeError(f"Athena query {state.lower()}: {reason}")

    names, rows = [], []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        result_rows = page["ResultSet"]["Rows"]
        if not names:
            names = [c["Name"] for c in page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
            result_rows = result_rows[1:]  # the first row repeats the column names
        rows.extend([d.get("VarCharValue") for d in r["Data"]] for r in result_rows)
    scanned = execution.get("Statistics", {}).get("DataScannedInBytes", 0)
    return names, rows, scanned


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "sql", nargs="?", default=CHECK_SQL, help="SQL to run (default: reconciliation)"
    )
    parser.add_argument("--workgroup", required=True)
    parser.add_argument("--database", required=True)
    args = parser.parse_args()
    names, rows, scanned = run_query(args.sql, args.workgroup, args.database)
    print(" | ".join(names))
    for row in rows:
        print(" | ".join("" if v is None else v for v in row))
    print(f"({len(rows)} rows, {scanned / 1_000_000:.2f} MB scanned)")


if __name__ == "__main__":
    main()
