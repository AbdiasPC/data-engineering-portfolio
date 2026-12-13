"""Load landed store extracts from raw into bronze: typed Parquet.

Extraction lands each run untouched in raw, as gzipped JSON Lines with a
manifest (see ``retail.extract``). This step turns every landed run that
bronze doesn't have yet into Parquet, with the column types recorded at
extraction and the run's metadata::

    raw:    raw/rds/<table>/ingest_date=…/run_id=<id>/part-0000.jsonl.gz + _manifest.json
    bronze: bronze/rds/<table>/ingest_date=…/run_id=<id>/part-0000.parquet + _manifest.json

Rows get ``_run_id``, ``_extracted_at``, ``_wm_from``, ``_wm_to`` and ``_op``
(``D`` for soft-deleted rows, otherwise ``U``), as before.

* **Only finished runs are loaded:** a raw run counts once its manifest
  exists, so files from a crashed extraction are never read.
* **Idempotent:** a run whose bronze manifest exists is skipped, and the
  bronze manifest is written last, so a crash mid-load is redone next time.
* **Rebuildable:** bronze depends only on raw. ``--rebuild`` reloads every
  landed run still in raw, without touching the store database.

Run it from the command line::

    python -m retail.load_bronze --lake file://data/lake
"""

import argparse
import base64
import gzip
import io
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import polars as pl

from dataplat.lake import MissingInfrastructure, ObjectStore, open_store
from retail import ops
from retail.extract import load_config

RAW = "raw/rds"
BRONZE = "bronze/rds"
LOADER_VERSION = "1.0.0"


@dataclass(frozen=True)
class LoadResult:
    table: str
    run_id: str
    status: str  # "loaded" or "already loaded"
    rows: int
    raw_bytes: int
    bronze_bytes: int
    prefix: str
    started_at: datetime | None = None
    ended_at: datetime | None = None


def decode_schema(encoded: str) -> dict[str, pl.DataType]:
    return dict(pl.read_ipc(io.BytesIO(base64.b64decode(encoded))).schema)


def _typed(column: str, dtype: pl.DataType) -> pl.Expr:
    """Turn one JSON text column back into its recorded type."""
    value = pl.col(column)
    if dtype == pl.Null or dtype == pl.String:
        return value.cast(dtype)
    if dtype == pl.Boolean:
        return pl.when(value.is_null()).then(None).otherwise(value == "true")
    if isinstance(dtype, pl.Datetime):
        parsed = value.str.replace(" ", "T").str.to_datetime(
            time_unit=dtype.time_unit, time_zone="UTC" if dtype.time_zone else None
        )
        return parsed.dt.convert_time_zone(dtype.time_zone) if dtype.time_zone else parsed
    if dtype == pl.Date:
        return value.str.to_date("%Y-%m-%d")
    return value.cast(dtype)


def read_raw_file(body: bytes, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    """A landed JSON Lines file, typed as the database returned it."""
    text = gzip.decompress(body)
    as_text = pl.read_ndjson(io.BytesIO(text), schema={c: pl.String for c in schema})
    return as_text.select(_typed(c, t).alias(c) for c, t in schema.items())


def _with_metadata(df: pl.DataFrame, manifest: dict) -> pl.DataFrame:
    deleted = pl.col("deleted_at").is_not_null() if "deleted_at" in df.columns else pl.lit(False)
    return df.with_columns(
        pl.lit(manifest["run_id"]).alias("_run_id"),
        pl.lit(datetime.fromisoformat(manifest["extracted_at"])).alias("_extracted_at"),
        pl.lit(datetime.fromisoformat(manifest["wm_from"])).alias("_wm_from"),
        pl.lit(datetime.fromisoformat(manifest["wm_to"])).alias("_wm_to"),
        pl.when(deleted).then(pl.lit("D")).otherwise(pl.lit("U")).alias("_op"),
    )


def landed_runs(lake: ObjectStore, table: str | None = None) -> list[str]:
    """Raw run folders with a manifest, oldest first (prefix without the store root)."""
    keys = lake.list(f"{RAW}/{table}/" if table else f"{RAW}/")
    runs = [k.removesuffix("/_manifest.json") for k in keys if k.endswith("/_manifest.json")]
    return sorted(runs, key=lambda p: (p.split("/")[2], p.split("/")[3], p))


def load_run(lake: ObjectStore, raw_prefix: str, rebuild: bool = False) -> LoadResult:
    started_at = datetime.now(UTC)
    manifest = json.loads(lake.get(f"{raw_prefix}/_manifest.json"))
    bronze_prefix = BRONZE + raw_prefix.removeprefix(RAW)
    table, run_id = manifest["table"], manifest["run_id"]
    if not rebuild and lake.exists(f"{bronze_prefix}/_manifest.json"):
        return LoadResult(
            table,
            run_id,
            "already loaded",
            manifest["row_count"],
            manifest.get("bytes", 0),
            0,
            bronze_prefix,
        )

    schemas = manifest.get("schemas", {})
    files, rows, size = [], 0, 0
    for name in manifest["files"]:
        df = read_raw_file(lake.get(f"{raw_prefix}/{name}"), decode_schema(schemas[name]))
        buffer = io.BytesIO()
        _with_metadata(df, manifest).write_parquet(buffer, compression="zstd")
        out = name.replace(".jsonl.gz", ".parquet")
        lake.put(f"{bronze_prefix}/{out}", buffer.getvalue())
        files.append(out)
        rows += df.height
        size += buffer.tell()
    if rows != manifest["row_count"]:
        raise ValueError(
            f"{raw_prefix}: {rows} rows in the files, {manifest['row_count']} in the manifest"
        )

    bronze_manifest = {
        **{k: manifest[k] for k in ("run_id", "table", "mode", "wm_from", "wm_to", "extracted_at")},
        "row_count": rows,
        "bytes": size,
        "files": files,
        "columns": manifest["columns"],
        "raw_prefix": raw_prefix,
        "loaded_at": datetime.now(UTC).isoformat(),
        "loader_version": LOADER_VERSION,
    }
    lake.put(f"{bronze_prefix}/_manifest.json", json.dumps(bronze_manifest, indent=2).encode())
    return LoadResult(table, run_id, "loaded", rows, manifest.get("bytes", 0), size,
                      bronze_prefix, started_at, datetime.now(UTC))  # fmt: skip


def load_all(
    lake: ObjectStore,
    tables: list[str] | None = None,
    rebuild: bool = False,
    on_result: Callable[[LoadResult], None] | None = None,
) -> list[LoadResult]:
    runs = []
    for table in tables or [None]:
        runs.extend(landed_runs(lake, table))
    results = []
    for prefix in runs:
        started_at = datetime.now(UTC)
        try:
            results.append(load_run(lake, prefix, rebuild))
        except BaseException as error:
            ops.tag(error, *ops.load_target(prefix.split("/")[2]), started_at=started_at)
            raise
        if on_result:
            on_result(results[-1])
    return results


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--lake", default="file://data/lake")
    parser.add_argument("--tables", help="comma-separated subset (default: all)")
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="reload every landed run, even ones bronze already has",
    )
    args = parser.parse_args(argv)
    try:
        lake = open_store(args.lake)
    except MissingInfrastructure as error:
        raise SystemExit(str(error)) from error
    recorder = ops.Recorder(lake, "load_bronze")
    with recorder.recording():
        tables = args.tables.split(",") if args.tables else None
        results = load_all(lake, tables, args.rebuild, on_result=recorder.collect(ops.load_step))
        loaded_tables = {r.table for r in results if r.status == "loaded"}
        for table in tables or load_config():  # ran, found nothing new: skipped, not missing
            if table not in loaded_tables:
                target, inputs = ops.load_target(table)
                recorder.add(ops.nothing_new("load_bronze", target, inputs, recorder.started_at))
    loaded = [r for r in results if r.status == "loaded"]
    for r in loaded:
        print(f"{r.table:>22}: {r.rows:>8,} rows  -> {r.prefix}")
    print(f"{len(loaded)} run(s) loaded into bronze, {len(results) - len(loaded)} already there")


if __name__ == "__main__":
    main()
