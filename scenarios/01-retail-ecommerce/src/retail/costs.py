"""What the project costs: daily spend by AWS service, and what Athena scanned.

Two sources, one row per day and service in ``retail_costs`` (``data_ops``):

* **Cost Explorer**: the account's cost per service and day, as billed, before
  credits and refunds (the account runs on credits, which would hide it). The
  account holds only this portfolio, so it's the project's cost. Each call
  costs $0.01, so this runs once a day, and AWS finishes a day's numbers about
  a day late: every run collects the last ``--days`` days again and replaces them.
* **Athena workgroup** ``retail``: every query of the day (the dashboards, SQL
  Lab, checks), the bytes it scanned and what that costs at $5 per TB, with
  Athena's 10 MB minimum per query. Exact on the day it runs, where Cost
  Explorer is late and rounds small amounts away.

Run it daily (the ``retail_costs`` DAG)::

    python -m retail.costs --lake s3://… --ops-database data_ops
"""

import argparse
import io
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta

import boto3
import polars as pl

from retail import ops
from retail.lake import ObjectStore, S3Store, open_store

ATHENA_USD_PER_TB = 5.0
ATHENA_MIN_BYTES = 10 * 1024**2  # billed per query, at least 10 MB
TB = 1024**4
NOT_CREDITS = {"Not": {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit", "Refund"]}}}


def cost_explorer(start: date, end: date, ce=None) -> list[dict]:
    """Cost per day and service in [start, end), before credits."""
    ce = ce or boto3.client("ce", region_name="us-east-1")  # Cost Explorer's only endpoint
    rows, token = [], None
    while True:
        kwargs = {"NextPageToken": token} if token else {}
        response = ce.get_cost_and_usage(
            TimePeriod={"Start": start.isoformat(), "End": end.isoformat()},
            Granularity="DAILY",
            Metrics=["UnblendedCost", "UsageQuantity"],
            GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}],
            Filter=NOT_CREDITS,
            **kwargs,
        )
        for period in response["ResultsByTime"]:
            day = date.fromisoformat(period["TimePeriod"]["Start"])
            for group in period["Groups"]:
                cost, usage = group["Metrics"]["UnblendedCost"], group["Metrics"]["UsageQuantity"]
                rows.append({
                    "cost_date": day, "source": "cost_explorer", "service": group["Keys"][0],
                    "cost_usd": float(cost["Amount"]), "usage_amount": float(usage["Amount"]),
                    "usage_unit": usage.get("Unit"), "queries": None, "bytes_scanned": None,
                })  # fmt: skip
        token = response.get("NextPageToken")
        if not token:
            return rows


def athena(workgroup: str, start: date, end: date, client=None) -> list[dict]:
    """Queries and bytes scanned per day in [start, end), and their cost."""
    client = client or boto3.client("athena")
    ids, newest_first = [], client.get_paginator("list_query_executions")
    oldest = datetime.combine(start, datetime.min.time(), UTC)
    for page in newest_first.paginate(WorkGroup=workgroup):
        batch = page["QueryExecutionIds"]
        if not batch:
            break
        ids.extend(batch)
        last = client.batch_get_query_execution(QueryExecutionIds=batch[-1:])["QueryExecutions"]
        if last and last[0]["Status"]["SubmissionDateTime"] < oldest:
            break  # listed newest first: the rest are older
    per_day: dict[date, list[int]] = defaultdict(lambda: [0, 0, 0])  # queries, scanned, billed
    for i in range(0, len(ids), 50):
        for query in client.batch_get_query_execution(QueryExecutionIds=ids[i : i + 50])[
            "QueryExecutions"
        ]:
            day = query["Status"]["SubmissionDateTime"].astimezone(UTC).date()
            if not start <= day < end:
                continue
            scanned = query.get("Statistics", {}).get("DataScannedInBytes", 0)
            totals = per_day[day]
            totals[0] += 1
            totals[1] += scanned
            totals[2] += max(scanned, ATHENA_MIN_BYTES) if scanned else 0
    return [
        {"cost_date": day, "source": "athena", "service": f"Athena workgroup {workgroup}",
         "cost_usd": billed / TB * ATHENA_USD_PER_TB, "usage_amount": scanned / 1024**3,
         "usage_unit": "GB scanned", "queries": queries, "bytes_scanned": scanned}
        for day, (queries, scanned, billed) in sorted(per_day.items())
    ]  # fmt: skip


def write_costs(lake: ObjectStore, rows: list[dict], days: list[date], source: str) -> list[str]:
    """One file per day and source; collecting a day again replaces it."""
    collected_at = ops._now()
    frame = pl.DataFrame(
        [{"project": ops.PROJECT, **r, "collected_at": collected_at} for r in rows],
        schema=ops.COST_SCHEMA, orient="row",
    )  # fmt: skip
    keys = []
    for day in days:
        key = f"{ops.COSTS}/run_date={day.isoformat()}/{source}.parquet"
        buffer = io.BytesIO()
        frame.filter(pl.col("cost_date") == day).write_parquet(buffer, compression="zstd")
        lake.put(key, buffer.getvalue())  # an empty day too: nothing spent, or not known yet
        keys.append(key)
    return keys


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lake", required=True)
    parser.add_argument("--days", type=int, default=3, help="collect again the last N days")
    parser.add_argument("--workgroup", default="retail")
    parser.add_argument("--ops-database", help="Glue database to register retail_costs in")
    args = parser.parse_args(argv)

    lake = open_store(args.lake)
    if not isinstance(lake, S3Store):
        print("not on AWS (the lake isn't on S3): no costs to collect")
        return
    today = datetime.now(UTC).date()
    days = [today - timedelta(days=n) for n in range(args.days, -1, -1)]  # today so far, too
    start, end = days[0], today + timedelta(days=1)
    for source, rows in (
        ("cost_explorer", cost_explorer(start, end)),
        ("athena", athena(args.workgroup, start, end)),
    ):
        write_costs(lake, rows, days, source)
        total = sum(r["cost_usd"] for r in rows)
        print(f"{source}: {len(rows)} rows, ${total:,.4f} from {start} to {today}")
    if args.ops_database:
        from retail import catalog

        tables = [t for t in ops.ops_tables(lake) if t.name == f"{ops.PROJECT}_costs"]
        catalog.register(lake, boto3.client("glue"), args.ops_database, tables)


if __name__ == "__main__":
    main()
