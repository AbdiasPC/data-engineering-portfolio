"""Moving Olist in time, and replaying each order's status history.

Two jobs:

1. **Date shift.** Olist covers 2016 to 2018. We move every timestamp forward by
   a whole number of weeks so the data ends near "today" in simulated time and
   every Monday stays a Monday (weekly patterns survive the shift).

2. **Status timeline.** Olist only stores an order's *final* status plus a few
   milestone timestamps. ``status_events`` rebuilds when each order became
   created, approved, shipped, delivered or reached a terminal status, and
   ``orders_as_of`` shows the store exactly as it was at any moment. The
   backfill uses that to load history up to a cutoff; the daily replay walks
   the same events forward day by day.

Rules for the timeline, documented because Olist doesn't record them:

* ``created`` at purchase; ``approved``, ``shipped`` and ``delivered`` at their
  milestone timestamps when present.
* ``delivered`` is used only for orders whose final status is delivered.
* Orders that end as canceled, unavailable, invoiced or processing reach that
  final status one day after their last known milestone (an assumption: Olist
  has no timestamp for it).
* Milestones recorded out of order in the source (e.g. approved before
  purchase) are moved forward to the previous milestone, so status never
  goes back in time.
"""

from datetime import date, datetime, timedelta

import polars as pl

STATUS_ORDER = ("created", "approved", "shipped", "delivered")
TERMINAL = ("canceled", "unavailable", "invoiced", "processing")
_TERMINAL_DELAY = timedelta(days=1)
_MILESTONES = {
    "approved": "order_approved_at",
    "shipped": "order_delivered_carrier_date",
    "delivered": "order_delivered_customer_date",
}


def week_aligned_offset(source_last: datetime, target_last: date) -> timedelta:
    """Return the whole-week shift that moves ``source_last`` to at most ``target_last``."""
    days = (target_last - source_last.date()).days
    return timedelta(weeks=days // 7)


def shift_frames(frames: dict[str, pl.DataFrame], offset: timedelta) -> dict[str, pl.DataFrame]:
    """Add ``offset`` to every datetime column of every frame."""
    return {
        name: df.with_columns(
            [pl.col(c) + offset for c, dtype in df.schema.items() if isinstance(dtype, pl.Datetime)]
        )
        for name, df in frames.items()
    }


def status_events(orders: pl.DataFrame) -> pl.DataFrame:
    """Rebuild each order's status history as ``(order_id, status, changed_at)`` rows."""
    base = orders.select(
        "order_id", "order_status", "order_purchase_timestamp", *_MILESTONES.values()
    )

    parts = [
        base.select(
            "order_id",
            pl.lit("created").alias("status"),
            pl.col("order_purchase_timestamp").alias("changed_at"),
        )
    ]
    for status, column in _MILESTONES.items():
        keep = pl.col(column).is_not_null()
        if status == "delivered":
            keep &= pl.col("order_status") == "delivered"
        parts.append(
            base.filter(keep).select(
                "order_id", pl.lit(status).alias("status"), pl.col(column).alias("changed_at")
            )
        )

    events = pl.concat(parts)
    rank = {s: i for i, s in enumerate(STATUS_ORDER)}
    events = (
        events.with_columns(pl.col("status").replace_strict(rank).alias("_rank"))
        .sort("order_id", "_rank")
        .with_columns(pl.col("changed_at").cum_max().over("order_id"))
    )

    last = events.group_by("order_id").agg(pl.col("changed_at").max().alias("_last"))
    terminal = (
        base.filter(pl.col("order_status").is_in(TERMINAL))
        .join(last, on="order_id")
        .select(
            "order_id",
            pl.col("order_status").alias("status"),
            (pl.col("_last") + _TERMINAL_DELAY).alias("changed_at"),
            pl.lit(len(STATUS_ORDER)).alias("_rank"),
        )
    )
    return (
        pl.concat([events, terminal], how="vertical_relaxed")
        .sort("order_id", "_rank")
        .drop("_rank")
    )


def orders_as_of(
    orders: pl.DataFrame, events: pl.DataFrame, moment: datetime
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Return the orders and status events visible at ``moment``.

    Orders placed after ``moment`` are excluded; milestone timestamps after it
    are hidden; each order's status is its latest event up to ``moment``.
    """
    visible_events = events.filter(pl.col("changed_at") <= moment)
    current = (
        visible_events.sort("order_id", "changed_at")
        .group_by("order_id", maintain_order=True)
        .agg(pl.col("status").last().alias("order_status"))
    )
    visible_orders = (
        orders.filter(pl.col("order_purchase_timestamp") <= moment)
        .drop("order_status")
        .join(current, on="order_id", how="left")
        .with_columns(
            [
                pl.when(pl.col(c) <= moment).then(pl.col(c)).otherwise(None).alias(c)
                for c in _MILESTONES.values()
            ]
        )
        .select(orders.columns)
    )
    return visible_orders, visible_events
