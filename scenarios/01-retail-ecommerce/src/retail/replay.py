"""The daily replay: the store comes alive one simulated day at a time.

After the backfill, each run of ``replay_days`` moves the simulation clock
forward and writes that day's changes into the store database:

* new orders, with their customers, items and payments;
* status changes of existing orders (approved, shipped, delivered, canceled),
  both on the order row and in the status history;
* reviews written that day;
* a few product price changes, drawn from the seeded generator.

Every change is recorded in the truth ledger first, then written to Postgres
in one transaction together with the new clock position, so a day is either
fully applied or not at all, and the same day is never applied twice.

Run it from the command line::

    python -m retail.replay --database-url postgresql://... --days 30

Web events for the same days land in the lake's raw zone,
``<lake>/raw/clickstream`` (``--clickstream-lake``), or in a local folder
(``--clickstream-dir``); see ``retail.clickstream``.
"""

import argparse
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import psycopg

from dataplat.lake import ObjectStore, open_store
from desim import DayResult, SimClock, TruthLedger, simulate_day
from retail.backfill import COLUMNS, to_store
from retail.clickstream import FAULTS as CLICKSTREAM_FAULTS
from retail.clickstream import Clickstream, FileSink, StoreSink
from retail.olist import load_olist
from retail.timeline import orders_as_of, shift_frames, status_events

SCENARIO = "retail"
_MILESTONES = ["status", "approved_at", "shipped_at", "delivered_at"]
_CENT = Decimal("0.01")

PriceLookup = Callable[[list[str]], dict[str, Decimal | None]]


@dataclass
class RetailReplay:
    """The retail scenario for ``desim.simulate_day``: what really happened each day.

    ``prices`` returns the current list price of products, so price changes
    build on the store's real state.
    """

    data: dict[str, pl.DataFrame]
    prices: PriceLookup
    price_changes_per_day: float = 5.0
    name: str = SCENARIO
    keys: Mapping[str, str] = field(
        default_factory=lambda: {
            "customers": "customer_id",
            "orders": "order_id",
            "order_items": "order_id",
            "payments": "order_id",
            "reviews": "review_id",
            "order_status_history": "order_id",
            "price_changes": "product_id",
        }
    )

    def __post_init__(self) -> None:
        self.events = status_events(self.data["orders"])
        self.product_ids = sorted(self.data["products"]["product_id"].to_list())

    @classmethod
    def from_olist(cls, olist: dict[str, pl.DataFrame], offset_days: int, prices: PriceLookup):
        return cls(shift_frames(olist, timedelta(days=offset_days)), prices)

    def generate(self, day: date, rng: np.random.Generator) -> dict[str, list[dict[str, Any]]]:
        start = datetime.combine(day, time.min)
        end = start + timedelta(days=1)
        moment = timedelta(microseconds=1)
        orders = self.data["orders"]

        before, _ = orders_as_of(orders, self.events, start - moment)
        after, _ = orders_as_of(orders, self.events, end - moment)
        before, after = to_store("orders", before), to_store("orders", after)

        new = after.join(before.select("order_id"), on="order_id", how="anti")
        changed = (
            after.join(before, on="order_id", how="inner", suffix="_before")
            .filter(
                pl.any_horizontal(pl.col(c).ne_missing(pl.col(f"{c}_before")) for c in _MILESTONES)
            )
            .select(after.columns)
        )
        new_ids = new.select("order_id")

        history = self.events.filter(
            (pl.col("changed_at") >= start) & (pl.col("changed_at") < end)
        ).join(after.select("order_id"), on="order_id", how="semi")

        reviews = (
            self.data["reviews"]
            .filter(
                (pl.col("review_creation_date") >= start) & (pl.col("review_creation_date") < end)
            )
            .join(after.select("order_id"), on="order_id", how="semi")
        )

        customers = self.data["customers"].join(
            new.select("customer_id"), on="customer_id", how="semi"
        )

        def rows(name: str, df: pl.DataFrame) -> list[dict[str, Any]]:
            return to_store(name, df).to_dicts()

        return {
            "customers": rows("customers", customers),
            "orders": pl.concat([new, changed]).sort("order_id").to_dicts(),
            "order_items": rows(
                "order_items", self.data["order_items"].join(new_ids, on="order_id", how="semi")
            ),
            "payments": rows(
                "payments", self.data["payments"].join(new_ids, on="order_id", how="semi")
            ),
            "reviews": rows("reviews", reviews),
            "order_status_history": rows("order_status_history", history.sort("changed_at")),
            "price_changes": self._price_changes(start, rng),
        }

    def _price_changes(self, start: datetime, rng: np.random.Generator) -> list[dict[str, Any]]:
        count = min(int(rng.poisson(self.price_changes_per_day)), len(self.product_ids))
        picks = sorted(rng.choice(len(self.product_ids), size=count, replace=False).tolist())
        products = [self.product_ids[i] for i in picks]
        current = self.prices(products)
        changes = []
        for product_id in products:
            factor = float(np.clip(rng.normal(0.0, 0.08), -0.3, 0.3))
            seconds = int(rng.integers(0, 86_400))
            old = current.get(product_id)
            if old is None:
                continue
            new = max(_CENT, (old * Decimal(str(1 + factor))).quantize(_CENT, ROUND_HALF_UP))
            if new == old:
                continue
            changes.append(
                {
                    "product_id": product_id,
                    "old_price": old,
                    "new_price": new,
                    "changed_at": start + timedelta(seconds=seconds),
                }
            )
        return changes


_WRITE_ORDER = (
    "customers",
    "orders",
    "order_items",
    "payments",
    "reviews",
    "order_status_history",
    "price_changes",
)


class PostgresSink:
    """Buffers a day's deliveries and writes them to the store in ``flush``."""

    def __init__(self, day: date) -> None:
        self.day = day
        self.pending: dict[str, list[dict[str, Any]]] = {name: [] for name in _WRITE_ORDER}

    def write(self, entity: str, rows: list[dict[str, Any]], arrives: date) -> None:
        if arrives != self.day:
            raise ValueError("late delivery isn't supported by the database sink")
        self.pending[entity].extend(rows)

    def flush(self, conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            for entity in _WRITE_ORDER:
                rows = self.pending[entity]
                if rows:
                    sql, params = _statement(entity, rows)
                    cur.executemany(sql, params)


def _statement(entity: str, rows: list[dict[str, Any]]) -> tuple[str, list[tuple]]:
    if entity == "price_changes":
        return (
            "UPDATE shop.products SET list_price = %s, price_updated_at = %s WHERE product_id = %s",
            [(r["new_price"], r["changed_at"], r["product_id"]) for r in rows],
        )
    columns = COLUMNS[entity]
    placeholders = ", ".join(["%s"] * len(columns))
    sql = f"INSERT INTO shop.{entity} ({', '.join(columns)}) VALUES ({placeholders})"
    if entity == "orders":
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in _MILESTONES)
        sql += f" ON CONFLICT (order_id) DO UPDATE SET {updates}"
    elif entity != "order_status_history":
        sql += " ON CONFLICT DO NOTHING"
    return sql, [tuple(r[c] for c in columns) for r in rows]


def db_prices(conn: psycopg.Connection) -> PriceLookup:
    def lookup(product_ids: list[str]) -> dict[str, Decimal | None]:
        rows = conn.execute(
            "SELECT product_id, list_price FROM shop.products WHERE product_id = ANY(%s)",
            (product_ids,),
        ).fetchall()
        return dict(rows)

    return lookup


@dataclass(frozen=True)
class ReplayDay:
    """What one replayed day produced: store changes, and clickstream if enabled."""

    store: DayResult
    clickstream: DayResult | None = None

    @property
    def day(self) -> date:
        return self.store.day


def replay_days(
    conn: psycopg.Connection,
    olist: dict[str, pl.DataFrame],
    ledger: TruthLedger,
    days: int,
    clickstream_dir: Path | ObjectStore | None = None,
    clickstream_scale: float = 1.0,
) -> list[ReplayDay]:
    """Replay up to ``days`` simulated days; stop early when the replay window ends.

    ``conn`` must be in autocommit mode, so each day commits on its own. With
    ``clickstream_dir`` (a local folder, or a store opened at the lake's raw
    landing), each day's web events are written there first: they're
    deterministic, so if the store transaction then fails, rerunning the day
    rewrites the same files.
    """
    if not conn.autocommit:
        raise ValueError("use an autocommit connection so each day commits on its own")
    seed, offset_days, clock_data = conn.execute(
        "SELECT base_seed, offset_days, clock FROM shop.sim_state WHERE id = 1"
    ).fetchone()
    scenario = RetailReplay.from_olist(olist, offset_days, db_prices(conn))
    clicks = (
        Clickstream.from_olist(olist, offset_days, clickstream_scale)
        if clickstream_dir is not None
        else None
    )
    clock = SimClock.from_dict(clock_data)

    results = []
    for _ in range(days):
        if clock.finished:
            break
        day = clock.today + timedelta(days=1)
        click_result = None
        if clicks is not None:
            click_result = simulate_day(
                clicks, day, base_seed=seed, ledger=ledger,
                sink=(
                    FileSink(clickstream_dir) if isinstance(clickstream_dir, Path)
                    else StoreSink(clickstream_dir)
                ),
                faults=CLICKSTREAM_FAULTS,
            )  # fmt: skip
        with conn.transaction():
            locked = conn.execute(
                "SELECT clock FROM shop.sim_state WHERE id = 1 FOR UPDATE"
            ).fetchone()[0]
            if SimClock.from_dict(locked).today != clock.today:
                raise RuntimeError("another replay moved the clock; start again")
            sink = PostgresSink(day)
            store_result = simulate_day(scenario, day, base_seed=seed, ledger=ledger, sink=sink)
            sink.flush(conn)
            clock.advance()
            conn.execute(
                "UPDATE shop.sim_state SET clock = %s WHERE id = 1",
                (json.dumps(clock.to_dict()),),
            )
        results.append(ReplayDay(store_result, click_result))
    return results


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--olist-dir", type=Path, default=Path("data/olist"))
    parser.add_argument("--ledger-dir", type=Path, default=Path("data/ledger"))
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--days", type=int, default=1)
    parser.add_argument(
        "--clickstream-dir", type=Path, default=Path("data/raw/clickstream"),
        help="where to write web events; pass an empty string to skip the clickstream",
    )  # fmt: skip
    parser.add_argument(
        "--clickstream-lake",
        help="land web events in the lake's raw zone instead (file://… or s3://…); "
        "they go under raw/clickstream/",
    )
    parser.add_argument(
        "--clickstream-scale", type=float, default=0.1,
        help="share of browsing sessions to generate (purchases are never sampled)",
    )  # fmt: skip
    parser.add_argument(
        "--finished-exit-code", type=int, default=0,
        help="exit code when the replay window is already finished (an orchestrator "
        "can map it to 'skipped')",
    )  # fmt: skip
    args = parser.parse_args(argv)
    click_dir = args.clickstream_dir if str(args.clickstream_dir) not in ("", ".") else None
    if args.clickstream_lake:
        click_dir = open_store(args.clickstream_lake.rstrip("/") + "/raw/clickstream")

    olist = load_olist(args.olist_dir)
    with psycopg.connect(args.database_url, autocommit=True) as conn:
        results = replay_days(
            conn, olist, TruthLedger(args.ledger_dir), args.days,
            clickstream_dir=click_dir, clickstream_scale=args.clickstream_scale,
        )  # fmt: skip

    if not results:
        print("The replay window is finished; nothing left to replay.")
        if args.finished_exit_code:
            raise SystemExit(args.finished_exit_code)
    for r in results:
        counts = r.store.truth_counts
        line = (
            f"{r.day}: {counts['orders']:>4} orders new or changed, "
            f"{counts['order_items']:>4} items, {counts['reviews']:>3} reviews, "
            f"{counts['price_changes']} price changes"
        )
        if r.clickstream is not None:
            clicks = r.clickstream.truth_counts
            line += f", {clicks['sessions']:>5} sessions, {clicks['events']:>6} events"
        print(line)


if __name__ == "__main__":
    main()
