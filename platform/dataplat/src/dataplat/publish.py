"""Publish silver and gold to the lake, so engines other than DuckDB can query them.

dbt builds silver and gold in the local DuckDB warehouse, rebuilt from bronze
on every run. This step copies every table of both layers to the lake as
Parquet, one folder per table::

    silver/silver_orders/silver_orders.parquet
    gold/fact_order_items/fact_order_items.parquet
    gold/bi_orders/bi_orders.parquet
    ...

and, when the lake is on S3, registers each one in the Glue catalog, along
with the domain's landing tables (raw and bronze, over the runs already
landed), which the domain describes (``retail.catalog``) and
``dataplat.catalog`` registers. Athena then queries every layer with plain
SQL: raw, bronze, silver and gold.

Who owns what: Terraform creates the catalog database and the Athena
workgroup (infrastructure). The tables come from dbt's models, so the pipeline
writes them here, with columns taken from the warehouse every run; a column
added to a dbt model reaches Athena on the next publish.

Types are converted to ones Athena reads from Parquet: 128-bit integers
become ``bigint``, timestamps with a time zone become UTC timestamps, and
anything without a Glue equivalent (intervals, lists) becomes text.

Run it from the command line::

    python -m retail.publish --warehouse data/warehouse/retail.duckdb \\
        --lake s3://retail-lake-<account>-<region> --catalog-database retail_lake
"""

import argparse
import os
import re
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import boto3
import duckdb
from botocore.exceptions import ClientError

from dataplat import catalog, ops
from dataplat.catalog import LandingTable
from dataplat.lake import MissingInfrastructure, ObjectStore, S3Store, open_store

LAYERS = ("silver", "gold")  # warehouse schema = folder in the lake

_PARQUET_INPUT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
_PARQUET_OUTPUT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
_PARQUET_SERDE = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"

# DuckDB type -> (Glue type, cast applied on export or None)
_SIMPLE_TYPES = {
    "BOOLEAN": ("boolean", None),
    "TINYINT": ("tinyint", None),
    "SMALLINT": ("smallint", None),
    "INTEGER": ("int", None),
    "BIGINT": ("bigint", None),
    "HUGEINT": ("bigint", "BIGINT"),
    "UTINYINT": ("smallint", "SMALLINT"),
    "USMALLINT": ("int", "INTEGER"),
    "UINTEGER": ("bigint", "BIGINT"),
    "UBIGINT": ("bigint", "BIGINT"),
    "FLOAT": ("float", None),
    "DOUBLE": ("double", None),
    "VARCHAR": ("string", None),
    "DATE": ("date", None),
    "TIMESTAMP": ("timestamp", None),
    "TIMESTAMP WITH TIME ZONE": ("timestamp", "TIMESTAMP"),
}


@dataclass(frozen=True)
class Column:
    name: str
    duckdb_type: str
    glue_type: str
    cast: str | None  # DuckDB type to cast to on export, if any

    @property
    def select_sql(self) -> str:
        quoted = f'"{self.name}"'
        return f"CAST({quoted} AS {self.cast}) AS {quoted}" if self.cast else quoted


def to_column(name: str, duckdb_type: str) -> Column:
    """Map one DuckDB column to its Glue type, and the cast needed to get there."""
    if duckdb_type in _SIMPLE_TYPES:
        glue_type, cast = _SIMPLE_TYPES[duckdb_type]
        return Column(name, duckdb_type, glue_type, cast)
    decimal = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", duckdb_type.replace(" ", ""))
    if decimal:
        precision, scale = decimal.groups()
        return Column(name, duckdb_type, f"decimal({precision},{scale})", None)
    return Column(name, duckdb_type, "string", "VARCHAR")


def layer_tables(con: duckdb.DuckDBPyConnection, layer: str) -> list[str]:
    rows = con.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY table_name",
        [layer],
    ).fetchall()
    return [name for (name,) in rows]


def table_columns(con: duckdb.DuckDBPyConnection, table: str, layer: str = "gold") -> list[Column]:
    rows = con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
        [layer, table],
    ).fetchall()
    return [to_column(name, data_type) for name, data_type in rows]


def export_table(
    con: duckdb.DuckDBPyConnection, table: str, columns: list[Column], layer: str = "gold"
) -> bytes:
    """One table as a Parquet file (bytes), with types Athena can read."""
    select = ", ".join(c.select_sql for c in columns)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / f"{table}.parquet"
        con.execute(
            f'COPY (SELECT {select} FROM {layer}."{table}") '
            f"TO '{path}' (FORMAT parquet, COMPRESSION zstd)"
        )
        return path.read_bytes()


def table_key(table: str, layer: str = "gold") -> str:
    return f"{layer}/{table}/{table}.parquet"


def glue_table_input(table: str, columns: list[Column], location: str, layer: str = "gold") -> dict:
    return {
        "Name": table,
        "Description": f"{layer.capitalize()} table {table}, published from the dbt warehouse.",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {
            "classification": "parquet",
            "managed_by": "dataplat.publish",
            "layer": layer,
        },
        "StorageDescriptor": {
            "Columns": [{"Name": c.name, "Type": c.glue_type} for c in columns],
            "Location": location,
            "InputFormat": _PARQUET_INPUT,
            "OutputFormat": _PARQUET_OUTPUT,
            "SerdeInfo": {"SerializationLibrary": _PARQUET_SERDE},
        },
    }


def register_table(glue, database: str, table_input: dict) -> str:
    """Create the Glue table, or update it if it exists. Returns what happened."""
    try:
        glue.create_table(DatabaseName=database, TableInput=table_input)
        return "created"
    except ClientError as error:
        if error.response["Error"]["Code"] != "AlreadyExistsException":
            raise
    glue.update_table(DatabaseName=database, TableInput=table_input)
    return "updated"


def check_database(glue, database: str) -> None:
    try:
        glue.get_database(Name=database)
    except ClientError as error:
        raise MissingInfrastructure(
            f"Glue database {database!r} doesn't exist. The catalog is created by "
            "Terraform: run `make infra-up` (Floci) or `make aws-apply` (AWS) first."
        ) from error


@dataclass(frozen=True)
class Published:
    layer: str
    table: str
    rows: int
    bytes: int
    started_at: datetime
    ended_at: datetime


def publish(
    warehouse: str | Path,
    store: ObjectStore,
    catalog_database: str | None = None,
    glue=None,
    on_table: Callable[["Published"], None] | None = None,
    landing: Callable[[S3Store], list[LandingTable]] | None = None,
) -> dict[str, int]:
    """Copy every silver and gold table to the lake and, on S3, register it in Glue.

    Returns the row count of each published table (names are unique across
    layers: silver tables are named ``silver_*``).
    """
    on_s3 = isinstance(store, S3Store)
    if on_s3 and catalog_database:
        glue = glue or boto3.client("glue")
        check_database(glue, catalog_database)

    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        tables = [(layer, t) for layer in LAYERS for t in layer_tables(con, layer)]
        if not any(layer == "gold" for layer, _ in tables):
            raise RuntimeError("no tables in schema 'gold': run the transform first")
        published = {}
        for layer, table in tables:
            started_at = datetime.now(UTC)
            try:
                columns = table_columns(con, table, layer)
                body = export_table(con, table, columns, layer)
                store.put(table_key(table, layer), body)
                rows = con.execute(f'SELECT count(*) FROM {layer}."{table}"').fetchone()[0]
                published[table] = rows
                status = ""
                if on_s3 and catalog_database:
                    location = f"s3://{store.bucket}/{store._key(f'{layer}/{table}')}/"
                    status = register_table(
                        glue, catalog_database, glue_table_input(table, columns, location, layer)
                    )
            except BaseException as error:
                ops.tag(error, *ops.publish_target(layer, table), started_at=started_at)
                raise
            if on_table:
                on_table(Published(layer, table, rows, len(body), started_at, datetime.now(UTC)))
            print(f"{layer}.{table}: {rows} rows{f', catalog table {status}' if status else ''}")
        if on_s3 and catalog_database and landing:  # raw and bronze, over the runs there
            catalog.register(store, glue, catalog_database, landing(store))
        return published
    finally:
        con.close()


def main(argv: list[str] | None = None,
         landing: Callable[[S3Store], list[LandingTable]] | None = None) -> None:  # fmt: skip
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--warehouse", required=True, help="DuckDB file dbt builds")
    parser.add_argument("--lake", required=True, help="file://… or s3://…")
    parser.add_argument(
        "--catalog-database",
        default=os.environ.get("CATALOG_DATABASE"),
        help="Glue database to register the tables in (S3 lakes only)",
    )
    args = parser.parse_args(argv)
    try:
        store = open_store(args.lake)
    except MissingInfrastructure as error:
        raise SystemExit(f"Missing infrastructure: {error}") from None
    recorder = ops.Recorder(store, "publish")
    try:
        with recorder.recording():
            on_table = recorder.collect(ops.publish_step)
            tables = publish(args.warehouse, store, args.catalog_database,
                             on_table=on_table, landing=landing)  # fmt: skip
    except MissingInfrastructure as error:
        raise SystemExit(f"Missing infrastructure: {error}") from None
    print(f"Published {len(tables)} silver and gold tables to {store.url}/")


if __name__ == "__main__":
    main()
