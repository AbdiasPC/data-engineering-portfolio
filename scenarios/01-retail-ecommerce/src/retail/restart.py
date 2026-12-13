"""Start the replay over: a fresh store, an empty lake, no watermarks.

What the pipeline has built is removed, then the backfill runs again, so the
next DAG run is day 1 of a new replay window ending this week:

* the lake, except ``ops/`` (the run history in ``data_ops`` is kept);
* each table's watermark and lock;
* on S3, the Glue tables of the lake's database (``retail_lake``): partitions
  of the old dates would point at nothing. Publishing creates them again;
* the replay's ledger and the dbt warehouse under the data folder;
* the store's ``shop`` schema, dropped and loaded again (``retail.backfill``).

Pause the DAG first, and wait for its running run: ``make runtime-replay-restart``
does both. Running it twice is safe.

The store URL is ``--database-url``, else ``RETAIL_DATABASE_URL``, else built
from the RDS secret (``RETAIL_DATABASE_SECRET_ARN`` and ``RETAIL_DATABASE_HOST``).
The other options default to the runtime's settings (``RETAIL_DATA_DIR``,
``RETAIL_LAKE_URL``, ``RETAIL_STATE_URL``, ``RETAIL_CATALOG_DATABASE``), so in
its containers this is enough::

    python -m retail.restart
"""

import argparse
import os
import shutil
from datetime import date
from pathlib import Path

import boto3

from dataplat import awscreds
from dataplat.lake import LocalStore, ObjectStore, S3Store, open_store
from dataplat.state import open_state
from retail import backfill
from retail.extract import load_config

KEEP = ("ops/",)  # the run history of every project, in data_ops
LOCAL_DIRS = ("ledger", "warehouse", "raw/clickstream")


def clear_lake(store: ObjectStore) -> int:
    """Delete every object outside ``KEEP``; return how many."""
    keys = [k for k in store.list() if not k.startswith(KEEP)]
    if isinstance(store, S3Store):
        # 1000 keys a request, instead of one request per key
        for start in range(0, len(keys), 1000):
            batch = [{"Key": store._key(k)} for k in keys[start : start + 1000]]
            response = store.client.delete_objects(
                Bucket=store.bucket, Delete={"Objects": batch, "Quiet": True}
            )
            if errors := response.get("Errors"):
                first = errors[0]
                raise RuntimeError(
                    f"{len(errors)} object(s) not deleted, e.g. {first['Key']}: {first['Message']}"
                )
    else:
        for key in keys:
            store.delete(key)
        if isinstance(store, LocalStore) and store.root.is_dir():
            # and the folders they leave empty, deepest first
            for folder in sorted(store.root.rglob("*"), key=lambda p: -len(p.parts)):
                if folder.is_dir() and not any(folder.iterdir()):
                    folder.rmdir()
    return len(keys)


def clear_state(url: str, tables: list[str]) -> None:
    """Forget each table's watermark and lock."""
    state = open_state(url)
    for table in tables:
        state.forget(table)


def drop_catalog_tables(database: str, glue=None) -> list[str]:
    """Delete every table in the Glue database; return their names."""
    glue = glue or boto3.client("glue")
    names = [
        table["Name"]
        for page in glue.get_paginator("get_tables").paginate(DatabaseName=database)
        for table in page["TableList"]
    ]
    for name in names:
        glue.delete_table(DatabaseName=database, Name=name)
    return names


def clear_local(data_dir: Path) -> None:
    """Delete the replay's ledger, the warehouse and local raw web events."""
    for name in LOCAL_DIRS:
        shutil.rmtree(data_dir / name, ignore_errors=True)


def store_url(given: str | None) -> str:
    if given or os.environ.get("RETAIL_DATABASE_URL"):
        return given or os.environ["RETAIL_DATABASE_URL"]
    if os.environ.get("RETAIL_DATABASE_SECRET_ARN"):
        return awscreds.database_url(
            os.environ["RETAIL_DATABASE_SECRET_ARN"],
            os.environ["RETAIL_DATABASE_HOST"],
            os.environ.get("RETAIL_DATABASE_NAME", "retail"),
        )
    raise SystemExit(
        "no store: give --database-url, RETAIL_DATABASE_URL or RETAIL_DATABASE_SECRET_ARN"
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    env = os.environ.get
    parser.add_argument("--data-dir", type=Path, default=Path(env("RETAIL_DATA_DIR", "data")))
    parser.add_argument("--lake", default=env("RETAIL_LAKE_URL", "file://data/lake"))
    parser.add_argument("--state", default=env("RETAIL_STATE_URL", "file://data/state"))
    parser.add_argument(
        "--catalog-database", default=env("RETAIL_CATALOG_DATABASE"),
        help="Glue database of the lake; S3 lakes only",
    )  # fmt: skip
    parser.add_argument("--database-url")
    parser.add_argument("--replay-days", type=int, default=90)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--today", type=date.fromisoformat, default=date.today())
    args = parser.parse_args(argv)

    # Everything that could stop us is checked before anything is deleted
    olist_dir = args.data_dir / "olist"
    if not (olist_dir / "olist_orders_dataset.csv").is_file():
        raise SystemExit(f"no Olist files in {olist_dir}: the backfill needs them")
    url = store_url(args.database_url)
    lake = open_store(args.lake)

    print(f"lake: {clear_lake(lake):,} objects deleted (kept {', '.join(KEEP)})")
    clear_state(args.state, list(load_config()))
    print("watermarks: cleared")
    if args.catalog_database and isinstance(lake, S3Store):
        dropped = drop_catalog_tables(args.catalog_database)
        print(f"catalog {args.catalog_database}: {len(dropped)} tables deleted")
    clear_local(args.data_dir)
    print(f"{args.data_dir}: {', '.join(LOCAL_DIRS)} deleted")

    counts = backfill.run(olist_dir, url, args.today, args.replay_days, args.seed, reset=True)
    print(f"store: reloaded, {counts['orders']:,} orders; the next run is day 1 of the replay")


if __name__ == "__main__":
    main()
