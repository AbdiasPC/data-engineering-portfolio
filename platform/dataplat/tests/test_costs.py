from datetime import UTC, date, datetime

import boto3
import polars as pl
from botocore.stub import ANY, Stubber

from dataplat import costs, ops
from dataplat.lake import LocalStore


def test_cost_explorer_rows_are_per_day_and_service_before_credits():
    ce = boto3.client("ce", region_name="us-east-1")
    group = lambda name, cost, usage: {  # noqa: E731
        "Keys": [name],
        "Metrics": {"UnblendedCost": {"Amount": cost, "Unit": "USD"},
                    "UsageQuantity": {"Amount": usage, "Unit": "N/A"}},
    }  # fmt: skip
    with Stubber(ce) as stub:
        stub.add_response("get_cost_and_usage", {"ResultsByTime": [
            {"TimePeriod": {"Start": "2026-12-10", "End": "2026-12-11"},
             "Groups": [group("Amazon Elastic Compute Cloud - Compute", "2.04", "24")]},
            {"TimePeriod": {"Start": "2026-12-11", "End": "2026-12-12"},
             "Groups": [group("Amazon Simple Storage Service", "0.0003", "120")]},
        ]}, {
            "TimePeriod": {"Start": "2026-12-10", "End": "2026-12-12"},
            "Granularity": "DAILY", "Metrics": ["UnblendedCost", "UsageQuantity"],
            "GroupBy": [{"Type": "DIMENSION", "Key": "SERVICE"}], "Filter": costs.NOT_CREDITS,
        })  # fmt: skip
        rows = costs.cost_explorer(date(2026, 12, 10), date(2026, 12, 12), ce)
    assert [(r["cost_date"], r["service"], r["cost_usd"]) for r in rows] == [
        (date(2026, 12, 10), "Amazon Elastic Compute Cloud - Compute", 2.04),
        (date(2026, 12, 11), "Amazon Simple Storage Service", 0.0003),
    ]
    assert costs.NOT_CREDITS["Not"]["Dimensions"]["Values"] == ["Credit", "Refund"]


def test_athena_usage_is_summed_per_day_with_the_10_mb_minimum():
    athena = boto3.client("athena", region_name="us-east-2")
    at = lambda day, hour: datetime(2026, 12, day, hour, tzinfo=UTC)  # noqa: E731
    queries = {
        "q1": (at(11, 9), 1024**3),  # 1 GB
        "q2": (at(11, 8), 1024),  # tiny: billed as 10 MB
        "q3": (at(11, 7), 0),  # DDL: free
        "q4": (at(9, 23), 5 * 1024**3),  # before the window: listing stops here
    }
    execution = lambda qid: {  # noqa: E731
        "QueryExecutionId": qid,
        "Status": {"State": "SUCCEEDED", "SubmissionDateTime": queries[qid][0]},
        "Statistics": {"DataScannedInBytes": queries[qid][1]},
    }
    with Stubber(athena) as stub:
        stub.add_response("list_query_executions", {"QueryExecutionIds": list(queries)},
                          {"WorkGroup": "retail"})  # fmt: skip
        stub.add_response("batch_get_query_execution", {"QueryExecutions": [execution("q4")]},
                          {"QueryExecutionIds": ["q4"]})  # fmt: skip
        stub.add_response("batch_get_query_execution",
                          {"QueryExecutions": [execution(q) for q in queries]},
                          {"QueryExecutionIds": ANY})  # fmt: skip
        (row,) = costs.athena("retail", date(2026, 12, 10), date(2026, 12, 12), athena)
    assert row["cost_date"] == date(2026, 12, 11) and row["queries"] == 3
    assert row["bytes_scanned"] == 1024**3 + 1024
    billed = 1024**3 + costs.ATHENA_MIN_BYTES
    assert row["cost_usd"] == billed / costs.TB * costs.ATHENA_USD_PER_TB


def test_collecting_a_day_again_replaces_it(tmp_path):
    lake = LocalStore(tmp_path / "lake")
    days = [date(2026, 12, 10), date(2026, 12, 11)]
    row = {"cost_date": days[0], "source": "athena", "service": "Athena workgroup retail",
           "cost_usd": 0.01, "usage_amount": 1.0, "usage_unit": "GB scanned",
           "queries": 3, "bytes_scanned": 1024}  # fmt: skip
    costs.write_costs(lake, [row], days, "athena")
    keys = costs.write_costs(lake, [{**row, "cost_usd": 0.02}], days, "athena")
    assert lake.list(ops.COSTS) == sorted(keys)  # one file per day and source
    first = pl.read_parquet(tmp_path / "lake" / keys[0])
    assert first.schema == pl.Schema(ops.COST_SCHEMA) and first["cost_usd"].to_list() == [0.02]
    assert pl.read_parquet(tmp_path / "lake" / keys[1]).is_empty()  # a day with nothing yet


def test_off_aws_there_is_nothing_to_collect(tmp_path, capsys):
    costs.main(["--lake", f"file://{tmp_path / 'lake'}"])
    assert "no costs to collect" in capsys.readouterr().out
