"""Register the raw and bronze layers in the Glue catalog, so Athena can query them.

Silver and gold are one Parquet file per table (see ``retail.publish``). Raw
and bronze are append-only folders of runs, so each is a partitioned table:

    raw_<table>         raw/rds/<table>/ingest_date=…/run_id=…/     JSON Lines, text
    bronze_<table>      bronze/rds/<table>/ingest_date=…/run_id=…/  Parquet, typed
    raw_clickstream     raw/clickstream/dt=…/hour=…/                JSON Lines
    bronze_clickstream  bronze/clickstream/dt=…/                    Parquet

Partitions are registered explicitly, one per **finished** run (a run whose
``_manifest.json`` exists), so files left by a crashed run never show up in
Athena. Files starting with ``_`` (the manifests) are ignored by Athena. Each
call adds only the partitions Glue doesn't have yet.

Raw columns stay text: raw is the untouched copy, and typing it is bronze's
job. Bronze columns come from the newest Parquet file of each table.
"""

import io
import json
from dataclasses import dataclass

import polars as pl
from botocore.exceptions import ClientError

from retail.compact import SCHEMA as CLICKSTREAM_SCHEMA
from retail.lake import S3Store

_PARQUET = {
    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
    "SerdeInfo": {
        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    },
}
_JSON = {
    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
    "SerdeInfo": {
        "SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe",
        "Parameters": {"ignore.malformed.json": "true"},
    },
}


def glue_type(dtype: pl.DataType) -> str:
    """The Glue (Hive) type Athena reads a Parquet column of this Polars type as."""
    if isinstance(dtype, pl.Decimal):
        return f"decimal({dtype.precision},{dtype.scale})"
    if isinstance(dtype, pl.Datetime):
        return "timestamp"
    return {
        pl.Boolean: "boolean",
        pl.Int8: "tinyint",
        pl.Int16: "smallint",
        pl.Int32: "int",
        pl.Int64: "bigint",
        pl.UInt8: "smallint",
        pl.UInt16: "int",
        pl.UInt32: "bigint",
        pl.UInt64: "bigint",
        pl.Float32: "float",
        pl.Float64: "double",
        pl.Date: "date",
    }.get(dtype.base_type(), "string")


@dataclass(frozen=True)
class LandingTable:
    name: str  # Glue table name
    prefix: str  # folder in the lake, without the store root
    partition_keys: tuple[str, ...]
    format: str  # "json" or "parquet"
    columns: list[tuple[str, str]]  # (name, glue type)
    partitions: list[tuple[str, ...]]  # finished partitions, as values


def _partition_values(key: str, prefix: str, depth: int) -> tuple[str, ...]:
    parts = key.removeprefix(prefix + "/").split("/")[:depth]
    return tuple(p.split("=", 1)[1] for p in parts)


def _bronze_schema(store, keys: list[str], prefix: str) -> dict:
    parquet = sorted(k for k in keys if k.startswith(prefix + "/") and k.endswith(".parquet"))
    return pl.read_parquet_schema(io.BytesIO(store.get(parquet[-1]))) if parquet else {}


def _raw_columns(store, keys: list[str], table: str, manifests: list[str]) -> list[str]:
    """The store's columns: from the newest manifest that recorded them, else from bronze.

    Runs of the same day sort by their random run id, and an empty run from
    before columns were always recorded has none, so newest-first until found.
    """
    for key in reversed(manifests):
        columns = json.loads(store.get(key)).get("columns")
        if columns:
            return columns
    schema = _bronze_schema(store, keys, f"bronze/rds/{table}")
    return [c for c in schema if not c.startswith("_")]


def landing_tables(store) -> list[LandingTable]:
    """Every raw and bronze table in the lake, with its finished partitions."""
    keys = store.list("raw/") + store.list("bronze/")
    tables: list[LandingTable] = []

    rds_tables = sorted(
        {k.split("/")[2] for k in keys if k.startswith(("raw/rds/", "bronze/rds/"))}
    )
    for table in rds_tables:
        for layer in ("raw", "bronze"):
            prefix = f"{layer}/rds/{table}"
            manifests = [
                k for k in keys if k.startswith(prefix + "/") and k.endswith("/_manifest.json")
            ]
            if not manifests:
                continue
            if layer == "raw":
                cols = [(c, "string") for c in _raw_columns(store, keys, table, manifests)]
            else:
                cols = [(c, glue_type(t)) for c, t in _bronze_schema(store, keys, prefix).items()]
            if not cols:
                continue
            tables.append(LandingTable(
                f"{layer}_{table}", prefix, ("ingest_date", "run_id"),
                "json" if layer == "raw" else "parquet", cols,
                sorted(_partition_values(k, prefix, 2) for k in manifests),
            ))  # fmt: skip

    raw_files = [k for k in keys if k.startswith("raw/clickstream/") and k.endswith(".json.gz")]
    if raw_files:
        tables.append(LandingTable(
            "raw_clickstream", "raw/clickstream", ("dt", "hour"), "json",
            [(c, "string") for c in CLICKSTREAM_SCHEMA],
            sorted({_partition_values(k, "raw/clickstream", 2) for k in raw_files}),
        ))  # fmt: skip

    prefix = "bronze/clickstream"
    manifests = [k for k in keys if k.startswith(prefix + "/") and k.endswith("/_manifest.json")]
    parquet = sorted(k for k in keys if k.startswith(prefix + "/") and k.endswith(".parquet"))
    if manifests and parquet:
        schema = pl.read_parquet_schema(io.BytesIO(store.get(parquet[-1])))
        tables.append(LandingTable(
            "bronze_clickstream", prefix, ("dt",), "parquet",
            [(c, glue_type(t)) for c, t in schema.items()],
            sorted(_partition_values(k, prefix, 1) for k in manifests),
        ))  # fmt: skip
    return tables


def _location(store: S3Store, prefix: str) -> str:
    return f"s3://{store.bucket}/{store._key(prefix)}/"


def table_input(store: S3Store, table: LandingTable) -> dict:
    layer = table.name.split("_", 1)[0]
    description = (
        f"Data operations monitor: {table.prefix}/ (see retail.ops)."
        if table.prefix.startswith("ops/")
        else f"{layer.capitalize()} layer: {table.prefix}/ (finished runs only)."
    )
    return {
        "Name": table.name,
        "Description": description,
        "TableType": "EXTERNAL_TABLE",
        "PartitionKeys": [{"Name": k, "Type": "string"} for k in table.partition_keys],
        "Parameters": {
            "classification": table.format,
            "managed_by": "retail.catalog",
            "layer": layer,
        },
        "StorageDescriptor": {
            "Columns": [{"Name": n, "Type": t} for n, t in table.columns],
            "Location": _location(store, table.prefix),
            **(_JSON if table.format == "json" else _PARQUET),
        },
    }


def _existing_partitions(glue, database: str, name: str) -> set[tuple[str, ...]]:
    found = set()
    for page in glue.get_paginator("get_partitions").paginate(
        DatabaseName=database, TableName=name
    ):
        found.update(tuple(p["Values"]) for p in page["Partitions"])
    return found


def register(store: S3Store, glue, database: str,
             tables: list[LandingTable] | None = None) -> dict[str, int]:  # fmt: skip
    """Create or update every raw and bronze table (or ``tables``); add its new partitions.

    Returns the number of partitions added per table.
    """
    added = {}
    for table in landing_tables(store) if tables is None else tables:
        spec = table_input(store, table)
        try:
            glue.create_table(DatabaseName=database, TableInput=spec)
        except ClientError as error:
            if error.response["Error"]["Code"] != "AlreadyExistsException":
                raise
            glue.update_table(DatabaseName=database, TableInput=spec)
        existing = _existing_partitions(glue, database, table.name)
        new = [p for p in table.partitions if p not in existing]
        descriptor = spec["StorageDescriptor"]
        for start in range(0, len(new), 100):  # Glue takes 100 partitions per call
            batch = [
                {
                    "Values": list(values),
                    "StorageDescriptor": {
                        **descriptor,
                        "Location": _location(
                            store,
                            "/".join(
                                [
                                    table.prefix,
                                    *(
                                        f"{k}={v}"
                                        for k, v in zip(table.partition_keys, values, strict=True)
                                    ),
                                ]
                            ),
                        ),
                    },
                }
                for values in new[start : start + 100]
            ]
            result = glue.batch_create_partition(
                DatabaseName=database, TableName=table.name, PartitionInputList=batch
            )
            errors = [e for e in result.get("Errors", [])
                      if e["ErrorDetail"]["ErrorCode"] != "AlreadyExistsException"]  # fmt: skip
            if errors:
                raise RuntimeError(f"{table.name}: could not add partitions: {errors[:3]}")
        added[table.name] = len(new)
        print(f"{table.name}: {len(table.partitions)} partitions, {len(new)} new")
    return added
