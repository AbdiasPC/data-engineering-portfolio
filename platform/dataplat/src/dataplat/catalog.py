"""Register partitioned folders of the lake as Glue tables, so Athena can query them.

A domain describes each folder as a ``LandingTable``: its Glue name, prefix,
partition keys, format, columns and the partitions that are finished. Partitions
are registered explicitly, so files left by a crashed run never show up in
Athena, and each call adds only the partitions Glue doesn't have yet. Files
starting with ``_`` (manifests) are ignored by Athena.
"""

from dataclasses import dataclass

import polars as pl
from botocore.exceptions import ClientError

from dataplat.lake import S3Store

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


def _location(store: S3Store, prefix: str) -> str:
    return f"s3://{store.bucket}/{store._key(prefix)}/"


def table_input(store: S3Store, table: LandingTable) -> dict:
    layer = table.name.split("_", 1)[0]
    description = (
        f"Data operations monitor: {table.prefix}/ (see dataplat.ops)."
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
            "managed_by": "dataplat.catalog",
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


def register(store: S3Store, glue, database: str, tables: list[LandingTable]) -> dict[str, int]:
    """Create or update each table, and add the partitions Glue doesn't have yet.

    Returns the number of partitions added per table.
    """
    added = {}
    for table in tables:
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
