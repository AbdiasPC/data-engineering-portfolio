"""The historical starting point: load Olist into the store database.

The last ``replay_days`` days of (shifted) Olist, up to its last busy day, are
kept for the daily replay; everything before is loaded at once, exactly as the
store looked at the end of the day before the replay starts:

* orders placed before the cutoff, with the status they had then;
* their items, payments and status history;
* reviews written before the cutoff;
* the customers of those orders, and the full seller and product catalog.

A product's starting ``list_price`` is the median price it sold for in Olist
(Olist has no list price; the replay changes prices over time).

Run it from the command line::

    python -m retail.backfill --olist-dir data/olist \\
        --database-url postgresql://... --replay-days 90 --seed 2026
"""

import argparse
import json
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from importlib import resources
from pathlib import Path

import polars as pl
import psycopg

from desim import SimClock
from retail.olist import load_olist
from retail.timeline import orders_as_of, shift_frames, status_events, week_aligned_offset

# Store column order per table; also the load order that respects foreign keys.
COLUMNS = {
    "customers": ["customer_id", "customer_unique_id", "zip_prefix", "city", "state"],
    "sellers": ["seller_id", "zip_prefix", "city", "state"],
    "products": [
        "product_id", "category", "category_en", "list_price",
        "weight_g", "length_cm", "height_cm", "width_cm",
    ],
    "orders": [
        "order_id", "customer_id", "status", "purchased_at", "approved_at",
        "shipped_at", "delivered_at", "estimated_delivery_at",
    ],
    "order_items": [
        "order_id", "order_item_id", "product_id", "seller_id",
        "shipping_limit_at", "price", "freight_value",
    ],
    "payments": ["order_id", "payment_seq", "payment_type", "installments", "amount"],
    "reviews": ["review_id", "order_id", "score", "created_at", "answered_at"],
    "order_status_history": ["order_id", "status", "changed_at"],
}  # fmt: skip

_RENAMES = {
    "customers": {
        "customer_zip_code_prefix": "zip_prefix",
        "customer_city": "city",
        "customer_state": "state",
    },
    "sellers": {"seller_zip_code_prefix": "zip_prefix", "seller_city": "city",
                "seller_state": "state"},
    "orders": {
        "order_status": "status",
        "order_purchase_timestamp": "purchased_at",
        "order_approved_at": "approved_at",
        "order_delivered_carrier_date": "shipped_at",
        "order_delivered_customer_date": "delivered_at",
        "order_estimated_delivery_date": "estimated_delivery_at",
    },
    "order_items": {"shipping_limit_date": "shipping_limit_at"},
    "payments": {"payment_sequential": "payment_seq", "payment_installments": "installments",
                 "payment_value": "amount"},
    "reviews": {"review_score": "score", "review_creation_date": "created_at",
                "review_answer_timestamp": "answered_at"},
}  # fmt: skip


@dataclass(frozen=True)
class BackfillPlan:
    """How Olist maps onto simulated time."""

    offset: timedelta
    replay_start: date
    last_day: date

    @property
    def cutoff(self) -> datetime:
        """The last moment included in the backfill."""
        return datetime.combine(self.replay_start, time.min) - timedelta(microseconds=1)

    def clock(self) -> SimClock:
        """A clock standing on the backfill day, ready to replay forward."""
        return SimClock(start=self.replay_start - timedelta(days=1), end=self.last_day)


BUSY_DAY_SHARE = 0.1
"""A day counts as busy when it has at least this share of the median daily orders."""


def last_busy_day(orders: pl.DataFrame, min_share: float = BUSY_DAY_SHARE) -> date:
    """Return the last day with a normal number of orders.

    Olist trails off after August 2018 (16 orders in September, 4 in October).
    Ending the replay at the very last order would leave weeks of nearly empty
    days, so the window ends at the last busy day instead; later stragglers are
    never replayed.
    """
    daily = orders.group_by(pl.col("order_purchase_timestamp").dt.date().alias("day")).len()
    threshold = max(1.0, min_share * daily["len"].median())
    return daily.filter(pl.col("len") >= threshold)["day"].max()


def make_plan(orders: pl.DataFrame, today: date, replay_days: int) -> BackfillPlan:
    """Shift Olist so its last busy day falls this week; keep the last ``replay_days`` days
    up to it for the replay."""
    if replay_days < 1:
        raise ValueError("replay_days must be at least 1")
    busy_end = last_busy_day(orders)
    offset = week_aligned_offset(datetime.combine(busy_end, time.min), today)
    last_day = busy_end + offset
    return BackfillPlan(offset, last_day - timedelta(days=replay_days - 1), last_day)


def prepare(olist: dict[str, pl.DataFrame], plan: BackfillPlan) -> dict[str, pl.DataFrame]:
    """Return the backfill rows per store table, in store column names."""
    data = shift_frames(olist, plan.offset)
    events = status_events(data["orders"])
    orders, visible_events = orders_as_of(data["orders"], events, plan.cutoff)
    order_ids = orders.select("order_id")

    products = (
        data["products"]
        .join(data["category_translation"], on="product_category_name", how="left")
        .join(
            data["order_items"]
            .group_by("product_id")
            .agg(pl.col("price").cast(pl.Float64).median().round(2).alias("list_price")),
            on="product_id",
            how="left",
        )
        .rename(
            {
                "product_category_name": "category",
                "product_category_name_english": "category_en",
                "product_weight_g": "weight_g",
                "product_length_cm": "length_cm",
                "product_height_cm": "height_cm",
                "product_width_cm": "width_cm",
            }
        )
    )

    tables = {
        "customers": data["customers"].join(
            orders.select("customer_id"), on="customer_id", how="semi"
        ),
        "sellers": data["sellers"],
        "products": products,
        "orders": orders,
        "order_items": data["order_items"].join(order_ids, on="order_id", how="semi"),
        "payments": data["payments"].join(order_ids, on="order_id", how="semi"),
        "reviews": data["reviews"]
        .join(order_ids, on="order_id", how="semi")
        .filter(pl.col("review_creation_date") <= plan.cutoff),
        "order_status_history": visible_events.join(order_ids, on="order_id", how="semi"),
    }
    return {name: to_store(name, tables[name]) for name in COLUMNS}


def to_store(name: str, df: pl.DataFrame) -> pl.DataFrame:
    """Rename an Olist-shaped frame to store column names, in store column order."""
    return df.rename(_RENAMES.get(name, {})).select(COLUMNS[name])


def apply_schema(conn: psycopg.Connection, reset: bool = False) -> None:
    """Create the store schema; with ``reset``, drop any existing one first."""
    if reset:
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")
    sql = resources.files("retail").joinpath("sql/schema.sql").read_text(encoding="utf-8")
    conn.execute(sql)


def load(
    conn: psycopg.Connection, tables: dict[str, pl.DataFrame], plan: BackfillPlan, seed: int
) -> dict[str, int]:
    """Copy the backfill into the store in one transaction; return row counts."""
    with conn.transaction():
        if conn.execute("SELECT EXISTS (SELECT 1 FROM shop.orders)").fetchone()[0]:
            raise RuntimeError("the store already has orders; use reset to start over")
        counts = {}
        with conn.cursor() as cur:
            for name, columns in COLUMNS.items():
                df = tables[name]
                with cur.copy(f"COPY shop.{name} ({', '.join(columns)}) FROM STDIN") as copy:
                    for row in df.iter_rows():
                        copy.write_row(row)
                counts[name] = df.height
            cur.execute(
                "INSERT INTO shop.sim_state (id, base_seed, offset_days, clock) "
                "VALUES (1, %s, %s, %s)",
                (seed, plan.offset.days, json.dumps(plan.clock().to_dict())),
            )
    return counts


def run(
    olist_dir: Path, database_url: str, today: date, replay_days: int, seed: int, reset: bool
) -> dict[str, int]:
    olist = load_olist(olist_dir)
    plan = make_plan(olist["orders"], today, replay_days)
    tables = prepare(olist, plan)
    with psycopg.connect(database_url) as conn:
        apply_schema(conn, reset=reset)
        return load(conn, tables, plan, seed)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--olist-dir", type=Path, default=Path("data/olist"))
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--replay-days", type=int, default=90)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument(
        "--today", type=date.fromisoformat, default=date.today(),
        help="simulated 'today' the data should end at (default: real today)",
    )  # fmt: skip
    parser.add_argument("--reset", action="store_true", help="drop and recreate the store")
    args = parser.parse_args(argv)

    counts = run(
        args.olist_dir, args.database_url, args.today, args.replay_days, args.seed, args.reset
    )
    for name, n in counts.items():
        print(f"{name:>22}: {n:>8,} rows")


if __name__ == "__main__":
    main()
