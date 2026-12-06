"""Incremental extraction from the store database into the bronze layer.

Each run, per table:

1. **Lock** the table in the watermark state and read its last watermark.
2. **Choose the window** using the database's own clock:
   ``(watermark - overlap, now - lag]``, with one ``now`` for all tables of
   a run, so every table is cut at the same moment. The lag leaves transactions still
   committing out of this run; the overlap rereads a little, so a slow commit
   stamped *before* the last watermark is still caught. A first run reads
   everything.
3. **Read** changed rows in pages (keyset pagination on the watermark column
   and primary key), read-only and with a statement timeout.
4. **Write** Parquet files plus a ``_manifest.json`` to
   ``bronze/rds/<table>/ingest_date=YYYY-MM-DD/run_id=<id>/``. Rows get
   ``_run_id``, ``_extracted_at``, ``_wm_from``, ``_wm_to`` and ``_op``
   (``D`` for soft-deleted rows, otherwise ``U``).
5. **Commit** the new watermark (``now - lag``) only after the manifest is
   written. A run that dies before that leaves files without a manifest,
   which downstream ignores, and the next run rereads the same window.

Bronze is append-only and may hold the same row more than once (overlap,
reruns); the silver layer deduplicates on primary key and watermark.

Run it from the command line::

    python -m retail.extract --database-url postgresql://... \\
        --lake file://data/lake --state file://data/state
"""

import argparse
import io
import json
import tomllib
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib import resources

import polars as pl
import psycopg
from psycopg import sql

from retail.lake import MissingInfrastructure, ObjectStore, open_store
from retail.state import LockedError, WatermarkState, open_state

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
EXTRACTOR_VERSION = "1.0.0"


@dataclass(frozen=True)
class TableConfig:
    name: str
    primary_key: list[str]
    watermark_column: str = "updated_at"
    lag_seconds: int = 30
    overlap_seconds: int = 600
    chunk_rows: int = 50_000

    @property
    def lag(self) -> timedelta:
        return timedelta(seconds=self.lag_seconds)

    @property
    def overlap(self) -> timedelta:
        return timedelta(seconds=self.overlap_seconds)


def load_config(text: str | None = None) -> dict[str, TableConfig]:
    """Read ``tables.toml`` (the packaged one unless ``text`` is given)."""
    if text is None:
        text = resources.files("retail").joinpath("config/tables.toml").read_text("utf-8")
    raw = tomllib.loads(text)
    defaults = raw.get("defaults", {})
    return {
        name: TableConfig(name=name, **{**defaults, **settings})
        for name, settings in raw["tables"].items()
    }


@dataclass(frozen=True)
class RunResult:
    table: str
    run_id: str
    rows: int
    files: int
    wm_from: datetime
    wm_to: datetime
    prefix: str


def _pages(conn: psycopg.Connection, cfg: TableConfig, wm_from: datetime, wm_to: datetime):
    """Yield (columns, rows) pages ordered by watermark column then primary key."""
    order = [cfg.watermark_column, *cfg.primary_key]
    order_sql = sql.SQL(", ").join(sql.Identifier(c) for c in order)
    base = sql.SQL("SELECT * FROM shop.{table} WHERE {wm} > %s AND {wm} <= %s").format(
        table=sql.Identifier(cfg.name), wm=sql.Identifier(cfg.watermark_column)
    )
    after: tuple | None = None
    while True:
        query, params = base, [wm_from, wm_to]
        if after is not None:
            query = query + sql.SQL(" AND ({}) > ({})").format(
                order_sql, sql.SQL(", ").join(sql.Placeholder() * len(order))
            )
            params += list(after)
        query = query + sql.SQL(" ORDER BY {} LIMIT {}").format(
            order_sql, sql.Literal(cfg.chunk_rows)
        )
        with conn.cursor() as cur:
            cur.execute(query, params)
            columns = [d.name for d in cur.description]
            rows = cur.fetchall()
        if not rows:
            return
        yield columns, rows
        last = dict(zip(columns, rows[-1], strict=True))
        after = tuple(last[c] for c in order)
        if len(rows) < cfg.chunk_rows:
            return


def _to_parquet(columns, rows, meta: dict) -> bytes:
    df = pl.DataFrame(rows, schema=columns, orient="row", infer_schema_length=None)
    deleted = pl.col("deleted_at").is_not_null() if "deleted_at" in columns else pl.lit(False)
    df = df.with_columns(
        pl.lit(meta["run_id"]).alias("_run_id"),
        pl.lit(meta["extracted_at"]).alias("_extracted_at"),
        pl.lit(meta["wm_from"]).alias("_wm_from"),
        pl.lit(meta["wm_to"]).alias("_wm_to"),
        pl.when(deleted).then(pl.lit("D")).otherwise(pl.lit("U")).alias("_op"),
    )
    buffer = io.BytesIO()
    df.write_parquet(buffer, compression="zstd")
    return buffer.getvalue()


def extract_table(
    conn: psycopg.Connection,
    cfg: TableConfig,
    state: WatermarkState,
    lake: ObjectStore,
    run_id: str | None = None,
    full: bool = False,
    now: datetime | None = None,
) -> RunResult:
    """Extract one table's changes into bronze and move its watermark.

    ``now`` is the database time the window is cut at; ``extract_all`` passes
    the same value to every table so they share one cutoff.
    """
    run_id = run_id or uuid.uuid4().hex
    watermark = state.acquire(cfg.name, run_id)
    try:
        if now is None:
            now = conn.execute("SELECT now()").fetchone()[0]
        wm_to = now - cfg.lag
        wm_from = EPOCH if full or watermark is None else watermark - cfg.overlap
        prefix = f"bronze/rds/{cfg.name}/ingest_date={now.date().isoformat()}/run_id={run_id}"
        meta = {"run_id": run_id, "extracted_at": now, "wm_from": wm_from, "wm_to": wm_to}

        files, total, schema = [], 0, None
        with conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '60s'")
            for columns, rows in _pages(conn, cfg, wm_from, wm_to):
                name = f"part-{len(files):04d}.parquet"
                lake.put(f"{prefix}/{name}", _to_parquet(columns, rows, meta))
                files.append(name)
                total += len(rows)
                schema = columns

        manifest = {
            "run_id": run_id,
            "table": cfg.name,
            "mode": "full" if wm_from == EPOCH else "incremental",
            "wm_from": wm_from.isoformat(),
            "wm_to": wm_to.isoformat(),
            "extracted_at": now.isoformat(),
            "row_count": total,
            "files": files,
            "columns": schema,
            "extractor_version": EXTRACTOR_VERSION,
        }
        lake.put(f"{prefix}/_manifest.json", json.dumps(manifest, indent=2).encode())
        state.commit(cfg.name, run_id, max(wm_to, watermark or EPOCH), total)
    except BaseException:
        state.release(cfg.name, run_id)
        raise
    return RunResult(cfg.name, run_id, total, len(files), wm_from, wm_to, prefix)


def extract_all(
    conn: psycopg.Connection,
    state: WatermarkState,
    lake: ObjectStore,
    tables: list[str] | None = None,
    full: bool = False,
    config: dict[str, TableConfig] | None = None,
) -> list[RunResult]:
    config = config or load_config()
    names = tables or list(config)
    unknown = set(names) - set(config)
    if unknown:
        raise ValueError(f"unknown tables: {sorted(unknown)}")
    # One cutoff for every table. Each table taking its own "now" a few
    # seconds apart could put a store transaction inside one table's window
    # and outside the next one's, e.g. an order's items without the order.
    now = conn.execute("SELECT now()").fetchone()[0]
    return [extract_table(conn, config[name], state, lake, full=full, now=now) for name in names]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--lake", default="file://data/lake")
    parser.add_argument("--state", default="file://data/state")
    parser.add_argument("--tables", help="comma-separated subset (default: all)")
    parser.add_argument("--full", action="store_true", help="ignore watermarks, read everything")
    args = parser.parse_args(argv)

    tables = args.tables.split(",") if args.tables else None
    with psycopg.connect(args.database_url, autocommit=True) as conn:
        try:
            results = extract_all(
                conn, open_state(args.state), open_store(args.lake), tables, args.full
            )
        except LockedError as error:
            raise SystemExit(f"another extraction is running: {error}") from error
        except MissingInfrastructure as error:
            raise SystemExit(str(error)) from error
    for r in results:
        print(f"{r.table:>22}: {r.rows:>8,} rows in {r.files} file(s)  -> {r.prefix}")


if __name__ == "__main__":
    main()
