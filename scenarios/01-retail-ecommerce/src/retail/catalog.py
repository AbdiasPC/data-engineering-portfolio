"""Register retail's raw and bronze layers in the Glue catalog, so Athena can query them.

Silver and gold are one Parquet file per table (see ``dataplat.publish``). Raw
and bronze are append-only folders of runs, so each is a partitioned table:

    raw_<table>         raw/rds/<table>/ingest_date=…/run_id=…/     JSON Lines, text
    bronze_<table>      bronze/rds/<table>/ingest_date=…/run_id=…/  Parquet, typed
    raw_clickstream     raw/clickstream/dt=…/hour=…/                JSON Lines
    bronze_clickstream  bronze/clickstream/dt=…/                    Parquet

A partition is one **finished** run (a run whose ``_manifest.json`` exists).
Raw columns stay text: raw is the untouched copy, and typing it is bronze's
job. Bronze columns come from the newest Parquet file of each table. The
registering itself is the platform's (``dataplat.catalog``).
"""

import io
import json

import polars as pl

from dataplat import catalog
from dataplat.catalog import LandingTable, glue_type
from dataplat.lake import S3Store
from retail.compact import SCHEMA as CLICKSTREAM_SCHEMA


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


def register(store: S3Store, glue, database: str,
             tables: list[LandingTable] | None = None) -> dict[str, int]:  # fmt: skip
    """Create or update every raw and bronze table (or ``tables``); add its new partitions."""
    tables = landing_tables(store) if tables is None else tables
    return catalog.register(store, glue, database, tables)
