from datetime import date, datetime, timedelta

import polars as pl
import psycopg
import pytest

from retail.backfill import COLUMNS, apply_schema, last_busy_day, load, make_plan, prepare, run

TODAY = date(2026, 12, 5)
REPLAY_DAYS = 30  # fixture runs 2018-01-01 .. 2018-03-05; cutoff lands in early February


@pytest.fixture
def plan(olist):
    return make_plan(olist["orders"], TODAY, REPLAY_DAYS)


@pytest.fixture
def tables(olist, plan):
    return prepare(olist, plan)


def by_id(df, key):
    return {row[key]: row for row in df.iter_rows(named=True)}


def test_plan_ends_this_week_and_keeps_replay_window(olist, plan):
    assert plan.offset.days % 7 == 0
    assert 0 <= (TODAY - plan.last_day).days < 7
    assert (plan.last_day - plan.replay_start).days == REPLAY_DAYS - 1
    assert plan.cutoff < datetime.combine(plan.replay_start, datetime.min.time())
    clock = plan.clock()
    assert clock.today == plan.replay_start - timedelta(days=1)
    assert clock.end == plan.last_day


def sparse_tail_orders():
    """Ten busy days (20 orders each), then three stragglers spread over two months."""
    start = datetime(2018, 8, 20, 12)
    times = [start + timedelta(days=d, minutes=m) for d in range(10) for m in range(20)]
    times += [datetime(2018, 9, 15), datetime(2018, 10, 1), datetime(2018, 10, 17)]
    return pl.DataFrame({"order_purchase_timestamp": times})


def test_last_busy_day_ignores_stragglers():
    assert last_busy_day(sparse_tail_orders()) == date(2018, 8, 29)


def test_plan_ends_at_last_busy_day_not_last_order():
    plan = make_plan(sparse_tail_orders(), TODAY, replay_days=5)
    assert plan.last_day == date(2018, 8, 29) + plan.offset
    assert 0 <= (TODAY - plan.last_day).days < 7
    assert plan.last_day.weekday() == date(2018, 8, 29).weekday()


def test_invalid_replay_window_is_rejected(olist):
    with pytest.raises(ValueError):
        make_plan(olist["orders"], TODAY, 0)


def test_tables_have_store_columns(tables):
    for name, columns in COLUMNS.items():
        assert tables[name].columns == columns


def test_only_orders_before_cutoff_are_loaded_with_their_status_then(tables, plan):
    orders = by_id(tables["orders"], "order_id")
    assert set(orders) == {"o1", "o2"}  # o3..o5 come later, in the replay
    assert orders["o1"]["status"] == "delivered"
    # o2 was shipped on Feb 2 and delivered on Feb 6 (unshifted): after the cutoff
    assert orders["o2"]["status"] == "shipped"
    assert orders["o2"]["delivered_at"] is None
    assert tables["order_status_history"]["changed_at"].max() <= plan.cutoff


def test_children_follow_their_orders(tables):
    assert set(tables["order_items"]["order_id"]) == {"o1", "o2"}
    assert set(tables["payments"]["order_id"]) == {"o1", "o2"}
    assert set(tables["customers"]["customer_id"]) == {"c1", "c2"}


def test_reviews_only_up_to_cutoff(tables):
    reviews = tables["reviews"]
    assert reviews.select("review_id", "order_id").rows() == [("r1", "o1")]


def test_catalog_is_complete_with_prices_and_english_categories(tables):
    products = by_id(tables["products"], "product_id")
    assert set(products) == {"p1", "p2", "p3"}
    assert products["p1"]["category_en"] == "health_beauty"
    assert products["p1"]["list_price"] == pytest.approx(47.45)  # median of 49.90 and 45.00
    assert products["p3"]["category"] is None
    assert tables["sellers"].height == 2


def test_timestamps_are_shifted(tables, plan):
    o1 = by_id(tables["orders"], "order_id")["o1"]
    assert o1["purchased_at"] == datetime(2018, 1, 1, 10) + plan.offset
    assert o1["purchased_at"].weekday() == datetime(2018, 1, 1).weekday()


# --- Postgres integration --------------------------------------------------------------


@pytest.fixture
def conn(database_url):
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")
        yield conn
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")


def count(conn, table):
    return conn.execute(f"SELECT count(*) FROM shop.{table}").fetchone()[0]


@pytest.mark.postgres
def test_backfill_loads_every_table(conn, olist_dir, database_url):
    counts = run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=False)
    for table, n in counts.items():
        assert count(conn, table) == n
    assert counts["orders"] == 2
    state = conn.execute("SELECT base_seed, offset_days, clock FROM shop.sim_state").fetchone()
    assert state[0] == 2026
    assert state[1] % 7 == 0
    assert state[2]["end"] is not None


@pytest.mark.postgres
def test_second_backfill_is_refused_unless_reset(conn, olist, olist_dir, database_url):
    run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=False)
    plan = make_plan(olist["orders"], TODAY, REPLAY_DAYS)
    with pytest.raises(RuntimeError, match="reset"):
        load(conn, prepare(olist, plan), plan, seed=2026)
    run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=True)
    assert count(conn, "orders") == 2


@pytest.mark.postgres
def test_updated_at_moves_on_update_and_business_time_does_not(conn, olist_dir, database_url):
    run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=False)
    before = conn.execute(
        "SELECT updated_at, purchased_at FROM shop.orders WHERE order_id = 'o2'"
    ).fetchone()
    conn.execute("UPDATE shop.orders SET status = 'delivered' WHERE order_id = 'o2'")
    after = conn.execute(
        "SELECT updated_at, purchased_at FROM shop.orders WHERE order_id = 'o2'"
    ).fetchone()
    assert after[0] > before[0]
    assert after[1] == before[1]


@pytest.mark.postgres
def test_schema_rejects_invalid_rows(conn):
    apply_schema(conn)
    conn.execute("INSERT INTO shop.customers (customer_id, customer_unique_id) VALUES ('c', 'u')")
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(
            "INSERT INTO shop.orders (order_id, customer_id, status, purchased_at) "
            "VALUES ('o', 'c', 'lost', now())"
        )
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        conn.execute(
            "INSERT INTO shop.orders (order_id, customer_id, status, purchased_at) "
            "VALUES ('o', 'nobody', 'created', now())"
        )


def test_prepare_does_not_modify_input(olist, plan):
    before = olist["orders"].clone()
    prepare(olist, plan)
    assert olist["orders"].equals(before)
    assert isinstance(olist["orders"], pl.DataFrame)
