from datetime import date, datetime, timedelta
from decimal import Decimal

import numpy as np
import polars as pl
import psycopg
import pytest

from desim import MemorySink, TruthLedger, simulate_day
from retail.backfill import make_plan, run
from retail.replay import RetailReplay, main, replay_days
from retail.timeline import orders_as_of, shift_frames, status_events

TODAY = date(2026, 12, 5)
REPLAY_DAYS = 30


def fixed_prices(product_ids):
    return dict.fromkeys(product_ids, Decimal("50.00"))


@pytest.fixture
def plan(olist):
    return make_plan(olist["orders"], TODAY, REPLAY_DAYS)


@pytest.fixture
def scenario(olist, plan):
    return RetailReplay.from_olist(olist, plan.offset.days, fixed_prices)


def unshifted(plan, y, m, d):
    """The simulated day that corresponds to an original Olist date."""
    return date(y, m, d) + plan.offset


def generate(scenario, day, seed=1):
    return scenario.generate(day, np.random.default_rng(seed))


def ids(rows, key="order_id"):
    return sorted({r[key] for r in rows})


# --- What a day contains (no database) ------------------------------------------------


def test_new_order_day_brings_customer_items_payments_and_history(scenario, plan):
    truth = generate(scenario, unshifted(plan, 2018, 2, 10))  # o3 placed and approved
    assert ids(truth["customers"], "customer_id") == ["c3"]
    o3 = next(r for r in truth["orders"] if r["order_id"] == "o3")
    assert o3["status"] == "approved"
    assert o3["approved_at"] is not None
    assert ids(truth["order_items"]) == ["o3"]
    assert ids(truth["payments"]) == ["o3"]
    assert [r["status"] for r in truth["order_status_history"]] == ["created", "approved"]


def test_status_change_day_updates_existing_order_only(scenario, plan):
    truth = generate(scenario, unshifted(plan, 2018, 2, 6))  # o2 delivered
    assert [(r["order_id"], r["status"]) for r in truth["orders"]] == [("o2", "delivered")]
    assert truth["customers"] == []
    assert truth["order_items"] == []
    assert [r["status"] for r in truth["order_status_history"]] == ["delivered"]


def test_reviews_arrive_on_their_creation_day(scenario, plan):
    truth = generate(scenario, unshifted(plan, 2018, 2, 7))
    assert [(r["review_id"], r["order_id"]) for r in truth["reviews"]] == [("r2", "o2")]


def test_quiet_day_has_no_order_changes(scenario, plan):
    truth = generate(scenario, unshifted(plan, 2018, 2, 20))
    for entity in ("customers", "orders", "order_items", "payments", "reviews"):
        assert truth[entity] == []


def test_price_changes_are_seeded_and_bounded(scenario, plan):
    day = unshifted(plan, 2018, 2, 20)
    first = generate(scenario, day, seed=7)["price_changes"]
    again = generate(scenario, day, seed=7)["price_changes"]
    assert first == again
    for change in first:
        assert change["old_price"] == Decimal("50.00")
        assert Decimal("35.00") <= change["new_price"] <= Decimal("65.00")
        assert change["new_price"] != change["old_price"]
        assert change["changed_at"].date() == day


def test_full_replay_reaches_the_final_olist_state(olist, scenario, plan, tmp_path):
    """Applying every day's truth to the backfill state reproduces Olist at the end."""
    orders = {}
    data = shift_frames(olist, plan.offset)
    start_state, _ = orders_as_of(data["orders"], status_events(data["orders"]), plan.cutoff)
    for row in start_state.iter_rows(named=True):
        orders[row["order_id"]] = row["order_status"]

    ledger, sink = TruthLedger(tmp_path / "ledger"), MemorySink()
    day = plan.replay_start
    while day <= plan.last_day:
        simulate_day(scenario, day, base_seed=1, ledger=ledger, sink=sink)
        for (entity, _), rows in sink.received.items():
            if entity == "orders":
                for row in rows:
                    orders[row["order_id"]] = row["status"]
        sink.received.clear()
        day += timedelta(days=1)

    final, _ = orders_as_of(
        data["orders"],
        status_events(data["orders"]),
        datetime.combine(plan.last_day, datetime.max.time()),
    )
    assert orders == dict(final.select("order_id", "order_status").rows())
    assert len(ledger.days("retail")) == REPLAY_DAYS


# --- Against Postgres -----------------------------------------------------------------


@pytest.fixture
def store(database_url, olist_dir):
    run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=True)
    with psycopg.connect(database_url, autocommit=True) as conn:
        yield conn
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")


def snapshot(conn):
    return {
        "orders": conn.execute(
            "SELECT order_id, status, approved_at, shipped_at, delivered_at "
            "FROM shop.orders ORDER BY order_id"
        ).fetchall(),
        "history": conn.execute(
            "SELECT order_id, status, changed_at FROM shop.order_status_history "
            "ORDER BY order_id, changed_at, status"
        ).fetchall(),
        "prices": conn.execute(
            "SELECT product_id, list_price FROM shop.products ORDER BY product_id"
        ).fetchall(),
        "reviews": conn.execute(
            "SELECT review_id, order_id FROM shop.reviews ORDER BY 1, 2"
        ).fetchall(),
    }


@pytest.mark.postgres
def test_replay_applies_every_day_and_stops_at_the_end(store, olist, tmp_path):
    results = replay_days(store, olist, TruthLedger(tmp_path / "ledger"), days=REPLAY_DAYS + 5)
    assert len(results) == REPLAY_DAYS

    orders = dict(store.execute("SELECT order_id, status FROM shop.orders").fetchall())
    assert orders == {
        "o1": "delivered", "o2": "delivered", "o3": "canceled",
        "o4": "shipped",
        "o5": "created",  # placed on the last day; it becomes unavailable after the window
    }  # fmt: skip
    assert store.execute("SELECT count(*) FROM shop.reviews").fetchone()[0] == 3
    clock = store.execute("SELECT clock FROM shop.sim_state").fetchone()[0]
    assert clock["today"] == clock["end"]
    assert replay_days(store, olist, TruthLedger(tmp_path / "ledger"), days=1) == []


@pytest.mark.postgres
def test_a_finished_replay_can_signal_an_orchestrator(store, olist, database_url, olist_dir,
                                                      tmp_path):  # fmt: skip
    """With --finished-exit-code, a replay past the window exits with that code
    (Airflow maps it to "skipped"); without it, it exits normally."""
    replay_days(store, olist, TruthLedger(tmp_path / "ledger"), days=REPLAY_DAYS)
    args = ["--olist-dir", str(olist_dir), "--ledger-dir", str(tmp_path / "ledger"),
            "--database-url", database_url, "--clickstream-dir", ""]  # fmt: skip
    main(args)  # nothing left, default: a normal exit
    with pytest.raises(SystemExit) as finished:
        main([*args, "--finished-exit-code", "99"])
    assert finished.value.code == 99


@pytest.mark.postgres
def test_replay_in_steps_equals_replay_in_one_go(store, olist, database_url, olist_dir, tmp_path):
    for _ in range(3):
        replay_days(store, olist, TruthLedger(tmp_path / "a"), days=10)
    stepped = snapshot(store)

    run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=True)
    replay_days(store, olist, TruthLedger(tmp_path / "b"), days=30)
    assert snapshot(store) == stepped


@pytest.mark.postgres
def test_database_matches_the_ledger(store, olist, tmp_path):
    ledger = TruthLedger(tmp_path / "ledger")
    before = dict(store.execute("SELECT product_id, list_price FROM shop.products").fetchall())
    replay_days(store, olist, ledger, days=REPLAY_DAYS)

    expected_prices = {k: (str(v) if v is not None else None) for k, v in before.items()}
    history_rows = 0
    for day in ledger.days("retail"):
        for change in ledger.truth("retail", day, "price_changes"):
            assert expected_prices[change["product_id"]] == change["old_price"]
            expected_prices[change["product_id"]] = change["new_price"]
        history_rows += len(ledger.truth("retail", day, "order_status_history"))

    after = store.execute("SELECT product_id, list_price FROM shop.products").fetchall()
    assert {k: (str(v) if v is not None else None) for k, v in after} == expected_prices
    backfilled = 7  # history rows loaded by the backfill for o1 (4) and o2 (3)
    total = store.execute("SELECT count(*) FROM shop.order_status_history").fetchone()[0]
    assert total == backfilled + history_rows


@pytest.mark.postgres
def test_status_updates_move_updated_at(store, olist, tmp_path):
    before = store.execute("SELECT updated_at FROM shop.orders WHERE order_id = 'o2'").fetchone()[0]
    replay_days(store, olist, TruthLedger(tmp_path / "ledger"), days=REPLAY_DAYS)
    after = store.execute("SELECT updated_at FROM shop.orders WHERE order_id = 'o2'").fetchone()[0]
    assert after > before


@pytest.mark.postgres
def test_replay_requires_autocommit(database_url, olist, tmp_path):
    with psycopg.connect(database_url) as conn, pytest.raises(ValueError, match="autocommit"):
        replay_days(conn, olist, TruthLedger(tmp_path), days=1)


def test_unknown_columns_never_reach_sql(scenario, plan):
    truth = generate(scenario, unshifted(plan, 2018, 2, 10))
    assert isinstance(truth["orders"][0]["purchased_at"], datetime)
    assert set(truth["orders"][0]) <= {
        "order_id", "customer_id", "status", "purchased_at", "approved_at",
        "shipped_at", "delivered_at", "estimated_delivery_at",
    }  # fmt: skip
    assert pl.DataFrame(truth["order_items"]).columns[0] == "order_id"
