from datetime import date, datetime, timedelta

import polars as pl

from retail.timeline import (
    orders_as_of,
    shift_frames,
    status_events,
    week_aligned_offset,
)


def history(events, order_id):
    rows = events.filter(pl.col("order_id") == order_id).sort("changed_at")
    return rows["status"].to_list(), rows["changed_at"].to_list()


def test_offset_is_whole_weeks_and_never_overshoots():
    last = datetime(2018, 10, 17, 18, 0)
    offset = week_aligned_offset(last, date(2026, 12, 5))
    assert offset.days % 7 == 0
    shifted = last + offset
    assert shifted.date() <= date(2026, 12, 5)
    assert (date(2026, 12, 5) - shifted.date()).days < 7


def test_shift_keeps_weekdays_and_only_moves_datetimes(olist):
    offset = timedelta(weeks=400)
    shifted = shift_frames(olist, offset)
    before = olist["orders"]["order_purchase_timestamp"]
    after = shifted["orders"]["order_purchase_timestamp"]
    assert (after - before).to_list() == [offset] * len(before)
    assert before.dt.weekday().to_list() == after.dt.weekday().to_list()
    assert shifted["order_items"]["price"].to_list() == olist["order_items"]["price"].to_list()


def test_delivered_order_has_full_history(olist):
    statuses, times = history(status_events(olist["orders"]), "o1")
    assert statuses == ["created", "approved", "shipped", "delivered"]
    assert times == sorted(times)


def test_canceled_order_ends_one_day_after_last_milestone(olist):
    statuses, times = history(status_events(olist["orders"]), "o3")
    assert statuses == ["created", "approved", "canceled"]
    assert times[-1] == datetime(2018, 2, 11, 14, 20)


def test_unavailable_order_without_approval(olist):
    statuses, _ = history(status_events(olist["orders"]), "o5")
    assert statuses == ["created", "unavailable"]


def test_in_transit_order_stays_shipped(olist):
    statuses, _ = history(status_events(olist["orders"]), "o4")
    assert statuses == ["created", "approved", "shipped"]


def test_out_of_order_milestones_never_go_back_in_time():
    orders = pl.DataFrame(
        {
            "order_id": ["x"],
            "order_status": ["delivered"],
            "order_purchase_timestamp": [datetime(2018, 1, 2)],
            "order_approved_at": [datetime(2018, 1, 1)],  # before purchase in the source
            "order_delivered_carrier_date": [datetime(2018, 1, 3)],
            "order_delivered_customer_date": [datetime(2018, 1, 5)],
        }
    )
    statuses, times = history(status_events(orders), "x")
    assert statuses == ["created", "approved", "shipped", "delivered"]
    assert times[1] == datetime(2018, 1, 2)
    assert times == sorted(times)


def test_as_of_hides_the_future(olist):
    orders, events = olist["orders"], status_events(olist["orders"])
    moment = datetime(2018, 2, 10, 14, 10)  # o3 placed, not yet approved
    visible, visible_events = orders_as_of(orders, events, moment)

    assert visible["order_id"].to_list() == ["o1", "o2", "o3"]
    by_id = {r["order_id"]: r for r in visible.iter_rows(named=True)}
    assert by_id["o1"]["order_status"] == "delivered"
    assert by_id["o3"]["order_status"] == "created"
    assert by_id["o3"]["order_approved_at"] is None
    assert visible_events["changed_at"].max() <= moment
    assert visible.columns == orders.columns


def test_as_of_mid_delivery_shows_shipped(olist):
    orders, events = olist["orders"], status_events(olist["orders"])
    visible, _ = orders_as_of(orders, events, datetime(2018, 1, 5))
    row = visible.row(0, named=True)
    assert row["order_status"] == "shipped"
    assert row["order_delivered_customer_date"] is None
    assert row["order_delivered_carrier_date"] == datetime(2018, 1, 3, 8)
