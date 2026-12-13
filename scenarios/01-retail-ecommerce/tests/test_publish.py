"""Publishing silver and gold: Parquet in the lake, tables in the Glue catalog."""

import io
import json
from decimal import Decimal

import boto3
import duckdb
import polars as pl
import pytest
from moto import mock_aws

from dataplat.lake import LocalStore, MissingInfrastructure, S3Store
from dataplat.publish import publish, table_key, to_column


@pytest.fixture
def warehouse(tmp_path):
    path = tmp_path / "retail.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA gold")
    con.execute(
        """
        CREATE TABLE gold.fact_order_items AS
        SELECT * FROM (VALUES
            ('o1', 1, 10.50::DECIMAL(12,2), true,  TIMESTAMP '2026-09-01 10:00:00',
             TIMESTAMPTZ '2026-09-01 10:00:00+00', DATE '2026-09-01', 3::HUGEINT, INTERVAL 2 DAY),
            ('o2', 2, 20.25::DECIMAL(12,2), false, TIMESTAMP '2026-09-02 11:30:00',
             TIMESTAMPTZ '2026-09-02 11:30:00+00', DATE '2026-09-02', 4::HUGEINT, INTERVAL 1 HOUR)
        ) AS t(order_id, qty, gmv, is_late, purchased_at, shipped_at, purchase_date, items, wait)
        """
    )
    con.execute("CREATE TABLE gold.dim_date AS SELECT DATE '2026-09-01' AS day")
    con.execute("CREATE SCHEMA silver")
    con.execute("CREATE TABLE silver.silver_orders AS SELECT 'o1' AS order_id")
    # views and other schemas (dbt seeds) are not published
    con.execute("CREATE VIEW gold.v_orders AS SELECT * FROM gold.fact_order_items")
    con.execute("CREATE SCHEMA reference")
    con.execute("CREATE TABLE reference.state_region AS SELECT 'SP' AS state")
    con.close()
    return path


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    with mock_aws():
        yield


def test_types_map_to_ones_athena_reads():
    assert to_column("a", "DECIMAL(12,2)").glue_type == "decimal(12,2)"
    assert to_column("a", "HUGEINT").glue_type == "bigint"
    assert to_column("a", "HUGEINT").cast == "BIGINT"
    assert to_column("a", "TIMESTAMP WITH TIME ZONE").glue_type == "timestamp"
    assert to_column("a", "VARCHAR").glue_type == "string"
    assert to_column("a", "INTERVAL").glue_type == "string"
    assert to_column("a", "INTEGER[]").cast == "VARCHAR"


def test_publishes_every_gold_table_to_a_local_lake(tmp_path, warehouse):
    store = LocalStore(tmp_path / "lake")
    published = publish(warehouse, store)
    assert published == {"silver_orders": 1, "dim_date": 1, "fact_order_items": 2}
    assert store.list("gold/") == [table_key("dim_date"), table_key("fact_order_items")]
    assert store.list("silver/") == [table_key("silver_orders", "silver")]
    assert not store.list("reference/")

    frame = pl.read_parquet(io.BytesIO(store.get(table_key("fact_order_items"))))
    assert frame["order_id"].to_list() == ["o1", "o2"]
    assert frame["gmv"].to_list() == [Decimal("10.50"), Decimal("20.25")]
    assert frame["items"].dtype == pl.Int64  # was HUGEINT
    assert frame["wait"].dtype == pl.String  # INTERVAL has no Glue type


def test_publishing_twice_overwrites_instead_of_adding_files(tmp_path, warehouse):
    store = LocalStore(tmp_path / "lake")
    publish(warehouse, store)
    publish(warehouse, store)
    assert len(store.list("gold/fact_order_items/")) == 1


def test_registers_tables_in_glue_with_matching_columns(warehouse, aws):
    boto3.client("s3").create_bucket(Bucket="lake")
    glue = boto3.client("glue")
    glue.create_database(DatabaseInput={"Name": "retail_lake"})
    store = S3Store("lake")

    publish(warehouse, store, "retail_lake", glue=glue)

    table = glue.get_table(DatabaseName="retail_lake", Name="fact_order_items")["Table"]
    descriptor = table["StorageDescriptor"]
    assert descriptor["Location"] == "s3://lake/gold/fact_order_items/"
    assert descriptor["SerdeInfo"]["SerializationLibrary"].endswith("ParquetHiveSerDe")
    types = {c["Name"]: c["Type"] for c in descriptor["Columns"]}
    assert types == {
        "order_id": "string",
        "qty": "int",
        "gmv": "decimal(12,2)",
        "is_late": "boolean",
        "purchased_at": "timestamp",
        "shipped_at": "timestamp",
        "purchase_date": "date",
        "items": "bigint",
        "wait": "string",
    }
    assert store.exists(table_key("fact_order_items"))
    silver = glue.get_table(DatabaseName="retail_lake", Name="silver_orders")["Table"]
    assert silver["StorageDescriptor"]["Location"] == "s3://lake/silver/silver_orders/"
    assert silver["Parameters"]["layer"] == "silver"


def test_a_second_publish_updates_the_catalog(warehouse, aws):
    boto3.client("s3").create_bucket(Bucket="lake")
    glue = boto3.client("glue")
    glue.create_database(DatabaseInput={"Name": "retail_lake"})
    publish(warehouse, S3Store("lake"), "retail_lake", glue=glue)

    con = duckdb.connect(str(warehouse))
    con.execute("ALTER TABLE gold.dim_date ADD COLUMN is_weekend BOOLEAN DEFAULT false")
    con.close()
    publish(warehouse, S3Store("lake"), "retail_lake", glue=glue)

    columns = glue.get_table(DatabaseName="retail_lake", Name="dim_date")["Table"][
        "StorageDescriptor"
    ]["Columns"]
    assert [c["Name"] for c in columns] == ["day", "is_weekend"]


def test_fails_clearly_without_the_catalog_database(warehouse, aws):
    boto3.client("s3").create_bucket(Bucket="lake")
    with pytest.raises(MissingInfrastructure, match="Terraform"):
        publish(warehouse, S3Store("lake"), "retail_lake")


def test_fails_when_gold_is_empty(tmp_path):
    path = tmp_path / "empty.duckdb"
    duckdb.connect(str(path)).close()
    with pytest.raises(RuntimeError, match="run the transform first"):
        publish(path, LocalStore(tmp_path / "lake"))


class FakeAthena:
    """Just enough of the Athena client: one query that runs, then finishes."""

    def __init__(self, state="SUCCEEDED", pages=None):
        self.state, self.pages, self.started, self.polls = state, pages or [], None, 0

    def start_query_execution(self, **kwargs):
        self.started = kwargs
        return {"QueryExecutionId": "q1"}

    def get_query_execution(self, QueryExecutionId):
        self.polls += 1
        state = "RUNNING" if self.polls == 1 else self.state
        return {
            "QueryExecution": {
                "Status": {"State": state, "StateChangeReason": "scan limit exceeded"},
                "Statistics": {"DataScannedInBytes": 2_500_000},
            }
        }

    def get_paginator(self, name):
        pages = self.pages

        class Paginator:
            def paginate(self, QueryExecutionId):
                return iter(pages)

        return Paginator()


def page(rows, names=None):
    result = {"ResultSet": {"Rows": [{"Data": [{"VarCharValue": v} for v in r]} for r in rows]}}
    if names:
        result["ResultSet"]["ResultSetMetadata"] = {"ColumnInfo": [{"Name": n} for n in names]}
    return result


def test_athena_query_waits_and_reads_every_page():
    from dataplat.athena import run_query

    athena = FakeAthena(pages=[page([["gmv"], ["31.75"]], names=["gmv"]), page([["12.00"]])])
    names, rows, scanned = run_query(
        "SELECT 1", "retail", "retail_lake", athena=athena, poll_seconds=0
    )
    assert athena.started["WorkGroup"] == "retail"
    assert athena.started["QueryExecutionContext"] == {"Database": "retail_lake"}
    assert names == ["gmv"]
    assert rows == [["31.75"], ["12.00"]]  # header row dropped, second page kept
    assert scanned == 2_500_000


def test_athena_query_failure_says_why():
    from dataplat.athena import run_query

    with pytest.raises(RuntimeError, match="failed: scan limit exceeded"):
        run_query(
            "SELECT 1", "retail", "retail_lake", athena=FakeAthena(state="FAILED"), poll_seconds=0
        )


def test_raw_and_bronze_are_cataloged_with_one_partition_per_finished_run(warehouse, aws):
    """Athena sees every layer; a crashed run (no manifest) never shows up."""
    import gzip as _gzip

    from dataplat.lake import open_store
    from retail.extract import _frame, _to_jsonl_gz, encode_schema
    from retail.load_bronze import load_all

    boto3.client("s3").create_bucket(Bucket="lake")
    glue = boto3.client("glue")
    glue.create_database(DatabaseInput={"Name": "retail_lake"})
    lake = open_store("s3://lake")

    df = _frame(["order_id", "price"], [("o1", Decimal("1.50")), ("o2", Decimal("2.00"))])
    for run in ("r1", "r2"):
        prefix = f"raw/rds/orders/ingest_date=2026-12-08/run_id={run}"
        lake.put(f"{prefix}/part-0000.jsonl.gz", _to_jsonl_gz(df))
        lake.put(f"{prefix}/_manifest.json", json.dumps({
            "run_id": run, "table": "orders", "mode": "full", "row_count": 2,
            "wm_from": "1970-01-01T00:00:00+00:00", "wm_to": "2026-12-08T10:00:00+00:00",
            "extracted_at": "2026-12-08T10:00:30+00:00", "files": ["part-0000.jsonl.gz"],
            "columns": ["order_id", "price"], "schemas": {"part-0000.jsonl.gz": encode_schema(df)},
        }).encode())  # fmt: skip
    crashed = "raw/rds/orders/ingest_date=2026-12-08/run_id=crashed"
    lake.put(f"{crashed}/part-0000.jsonl.gz", _gzip.compress(b'{"order_id":"x"}\n'))
    load_all(lake)
    lake.put("raw/clickstream/dt=2026-12-08/hour=10/events-2026-12-08-10.json.gz", b"")

    from retail.catalog import landing_tables

    publish(warehouse, lake, "retail_lake", glue=glue, landing=landing_tables)
    publish(warehouse, lake, "retail_lake", glue=glue, landing=landing_tables)  # nothing twice

    def partitions(name):
        pages = glue.get_paginator("get_partitions").paginate(
            DatabaseName="retail_lake", TableName=name
        )
        return sorted(tuple(p["Values"]) for page in pages for p in page["Partitions"])

    assert partitions("raw_orders") == [("2026-12-08", "r1"), ("2026-12-08", "r2")]
    assert partitions("bronze_orders") == [("2026-12-08", "r1"), ("2026-12-08", "r2")]
    assert partitions("raw_clickstream") == [("2026-12-08", "10")]
    raw = glue.get_table(DatabaseName="retail_lake", Name="raw_orders")["Table"]
    assert raw["StorageDescriptor"]["SerdeInfo"]["SerializationLibrary"].endswith("JsonSerDe")
    assert {c["Type"] for c in raw["StorageDescriptor"]["Columns"]} == {"string"}
    bronze = glue.get_table(DatabaseName="retail_lake", Name="bronze_orders")["Table"]
    types = {c["Name"]: c["Type"] for c in bronze["StorageDescriptor"]["Columns"]}
    assert types["price"] == "decimal(38,2)" and types["_extracted_at"] == "timestamp"
    assert [k["Name"] for k in bronze["PartitionKeys"]] == ["ingest_date", "run_id"]


def test_raw_columns_survive_an_empty_newest_run(aws):
    """Same-day runs sort by random run id; an empty one (no columns) must not hide the table."""
    from dataplat.lake import open_store
    from retail.catalog import landing_tables
    from retail.extract import _frame, _to_jsonl_gz

    boto3.client("s3").create_bucket(Bucket="lake")
    lake = open_store("s3://lake")
    df = _frame(["seller_id", "city"], [("s1", "Recife")])
    runs = {"aaa": (["part-0000.jsonl.gz"], ["seller_id", "city"]), "zzz": ([], None)}
    for run, (files, columns) in runs.items():
        prefix = f"raw/rds/sellers/ingest_date=2026-12-09/run_id={run}"
        for name in files:
            lake.put(f"{prefix}/{name}", _to_jsonl_gz(df))
        lake.put(f"{prefix}/_manifest.json", json.dumps({
            "run_id": run, "table": "sellers", "mode": "incremental", "row_count": len(files),
            "files": files, "columns": columns, "schemas": {},
        }).encode())  # fmt: skip
    tables = {t.name: t for t in landing_tables(lake)}
    assert [c for c, _ in tables["raw_sellers"].columns] == ["seller_id", "city"]

    # only empty runs left in raw: the columns come from bronze instead
    lake.delete("raw/rds/sellers/ingest_date=2026-12-09/run_id=aaa/part-0000.jsonl.gz")
    lake.delete("raw/rds/sellers/ingest_date=2026-12-09/run_id=aaa/_manifest.json")
    buffer = io.BytesIO()
    df.with_columns(_run_id=pl.lit("old")).write_parquet(buffer)
    lake.put("bronze/rds/sellers/ingest_date=2026-12-01/run_id=old/part-0000.parquet",
             buffer.getvalue())  # fmt: skip
    tables = {t.name: t for t in landing_tables(lake)}
    assert [c for c, _ in tables["raw_sellers"].columns] == ["seller_id", "city"]


def test_publishing_records_one_step_per_table_for_the_monitor(tmp_path, warehouse, monkeypatch):
    from dataplat import ops
    from retail.publish import main

    monkeypatch.setenv("DATAPLAT_EXECUTION_ID", "make-1")
    monkeypatch.setattr("sys.argv", ["publish", "--warehouse", str(warehouse),
                                     "--lake", f"file://{tmp_path / 'lake'}"])  # fmt: skip
    main()
    lake = LocalStore(tmp_path / "lake")
    steps = ops.read_steps(lake, ops.step_keys(lake, execution_id="make-1"))
    rows = {r["table_name"]: r for r in steps.iter_rows(named=True)}
    assert set(rows) == {"silver_orders", "dim_date", "fact_order_items"}
    fact = rows["fact_order_items"]
    assert (fact["layer"], fact["schema_name"], fact["source_schema"]) == (
        "gold",
        "retail_lake",
        "gold",
    )
    assert fact["rows_out"] == 2 and fact["bytes_out"] > 0
    assert rows["silver_orders"]["layer"] == "silver"
