from collections import Counter
from datetime import date, datetime, timedelta

import numpy as np
import polars as pl
import psycopg
import pytest

from desim import MemorySink, TruthLedger, simulate_day
from retail.backfill import make_plan, run
from retail.clickstream import FAULTS, SCENARIO, Clickstream, FileSink, read_events
from retail.replay import replay_days

TODAY = date(2026, 12, 5)
REPLAY_DAYS = 30


def synthetic_shop(n_days=3, orders_per_day=40, seed=0):
    """A small Olist-shaped dataset with enough orders for traffic statistics."""
    rng = np.random.default_rng(seed)
    rows, items = [], []
    for d in range(n_days):
        for i in range(orders_per_day):
            oid = f"o{d}-{i}"
            ts = datetime(2026, 9, 1 + d, 8) + timedelta(minutes=int(rng.integers(0, 14 * 60)))
            rows.append({"order_id": oid, "customer_id": f"c{oid}", "order_purchase_timestamp": ts})
            for n in range(1 + int(rng.integers(0, 2))):
                items.append(
                    {"order_id": oid, "order_item_id": n + 1, "product_id": f"p{rng.integers(50)}"}
                )
    orders = pl.DataFrame(rows)
    customers = orders.select(
        "customer_id", pl.col("customer_id").str.replace("c", "u").alias("customer_unique_id")
    )
    return {"orders": orders, "customers": customers, "order_items": pl.DataFrame(items)}


@pytest.fixture
def shop():
    return synthetic_shop()


def generate(scenario, day, seed=1):
    return scenario.generate(day, np.random.default_rng(seed))


def by_session(events):
    sessions = {}
    for e in events:
        sessions.setdefault(e["session_id"], []).append(e)
    return sessions


DAY = date(2026, 9, 2)


def test_every_order_has_exactly_one_purchase_event(shop):
    truth = generate(Clickstream(shop), DAY)
    purchases = [e for e in truth["events"] if e["event_type"] == "purchase"]
    day_orders = shop["orders"].filter(pl.col("order_purchase_timestamp").dt.date() == DAY)
    assert sorted(e["order_id"] for e in purchases) == sorted(day_orders["order_id"])
    times = dict(day_orders.select("order_id", "order_purchase_timestamp").rows())
    for e in purchases:
        assert e["event_ts"] == times[e["order_id"]]
        assert e["customer_unique_id"] == "u" + e["order_id"]


def test_converting_sessions_follow_the_funnel_with_bought_products(shop):
    truth = generate(Clickstream(shop), DAY)
    items = shop["order_items"]
    for session in truth["sessions"]:
        if not session["converting"]:
            continue
        events = sorted(by_session(truth["events"])[session["session_id"]],
                        key=lambda e: e["event_ts"])  # fmt: skip
        types = [e["event_type"] for e in events]
        assert types[0] == "page_view" and types[-2:] == ["checkout_start", "purchase"]
        for product in {e["product_id"] for e in events if e["product_id"]}:
            steps = [e["event_type"] for e in events if e["product_id"] == product]
            assert steps == ["product_view", "add_to_cart"]  # viewed, then carted
        assert types.index("checkout_start") > max(
            i for i, t in enumerate(types) if t == "add_to_cart"
        )
        bought = set(items.filter(pl.col("order_id") == session["order_id"])["product_id"])
        viewed = {e["product_id"] for e in events if e["event_type"] == "product_view"}
        assert viewed == bought


def test_browsing_sessions_never_purchase_and_respect_funnel_order(shop):
    truth = generate(Clickstream(shop), DAY)
    sessions = by_session(truth["events"])
    browsing = [s for s in truth["sessions"] if not s["converting"]]
    assert browsing
    for session in browsing:
        types = [e["event_type"] for e in sorted(sessions[session["session_id"]],
                                                  key=lambda e: e["event_ts"])]  # fmt: skip
        assert "purchase" not in types
        if "checkout_start" in types:
            assert "add_to_cart" in types


def test_conversion_rate_is_about_the_configured_one(shop):
    scenario = Clickstream(shop, conversion_rate=0.025)
    rates = []
    for d in range(3):
        sessions = generate(scenario, date(2026, 9, 1 + d), seed=d)["sessions"]
        rates.append(sum(s["converting"] for s in sessions) / len(sessions))
    assert 0.02 < np.mean(rates) < 0.031


def test_scale_samples_browsing_but_never_purchases(shop):
    full = generate(Clickstream(shop, scale=1.0), DAY)
    tenth = generate(Clickstream(shop, scale=0.1), DAY)
    purchases = lambda t: sorted(  # noqa: E731
        e["order_id"] for e in t["events"] if e["event_type"] == "purchase"
    )
    assert purchases(full) == purchases(tenth)
    browse = lambda t: sum(not s["converting"] for s in t["sessions"])  # noqa: E731
    assert 0.05 < browse(tenth) / browse(full) < 0.15


def test_email_and_direct_convert_better_than_paid_social(shop):
    scenario = Clickstream(shop)
    sessions = []
    for d in range(3):
        sessions += generate(scenario, date(2026, 9, 1 + d), seed=d)["sessions"]
    by_channel = Counter((s["utm_source"], s["converting"]) for s in sessions)

    def rate(source):
        return by_channel[(source, True)] / (
            by_channel[(source, True)] + by_channel[(source, False)]
        )

    assert rate("email") > rate("facebook")
    assert rate("direct") > rate("facebook")


def test_schema_v2_sessions_carry_app_version(shop):
    events = generate(Clickstream(shop), DAY)["events"]
    v2 = [e for e in events if e["schema_version"] == 2]
    assert 0.05 < len(v2) / len(events) < 0.3
    assert all("app_version" in e for e in v2)
    assert all("app_version" not in e for e in events if e["schema_version"] == 1)


def test_events_stay_within_their_day_and_are_reproducible(shop):
    first = generate(Clickstream(shop), DAY, seed=3)
    again = generate(Clickstream(shop), DAY, seed=3)
    assert first == again
    assert all(e["event_ts"].date() == DAY for e in first["events"])
    assert len({e["event_id"] for e in first["events"]}) == len(first["events"])


def test_popular_products_are_viewed_more(shop):
    events = []
    for d in range(3):
        events += generate(Clickstream(shop), date(2026, 9, 1 + d), seed=d)["events"]
    views = Counter(e["product_id"] for e in events
                    if e["event_type"] == "product_view")  # fmt: skip
    sold = Counter(shop["order_items"]["product_id"].to_list())
    top, bottom = sold.most_common()[0][0], sold.most_common()[-1][0]
    assert views[top] > views[bottom]


def test_no_orders_means_no_traffic(shop):
    truth = generate(Clickstream(shop), date(2026, 9, 20))
    assert truth == {"sessions": [], "events": []}


def test_invalid_settings_are_rejected(shop):
    with pytest.raises(ValueError):
        Clickstream(shop, scale=0)
    with pytest.raises(ValueError):
        Clickstream(shop, conversion_rate=1.5)


# --- Delivery: files, faults, ledger --------------------------------------------------


def simulate(shop, tmp_path, days=3):
    ledger, root = TruthLedger(tmp_path / "ledger"), tmp_path / "clicks"
    scenario = Clickstream(shop)
    for d in range(days):
        simulate_day(scenario, date(2026, 9, 1 + d), base_seed=5, ledger=ledger,
                     sink=FileSink(root), faults=FAULTS)  # fmt: skip
    return ledger, root


def test_files_land_in_hourly_partitions_by_arrival(shop, tmp_path):
    _, root = simulate(shop, tmp_path)
    paths = sorted(p.relative_to(root).as_posix() for p in root.rglob("*.json.gz"))
    assert paths
    for path in paths:
        dt, hour, name = path.split("/")
        assert dt.startswith("dt=2026-09-0") and hour.startswith("hour=")
        assert name.startswith(("events-", "late-from-"))


def test_delivered_events_are_explained_by_the_ledger(shop, tmp_path):
    ledger, root = simulate(shop, tmp_path)
    expected = Counter()
    for day in ledger.days(SCENARIO):
        expected.update(e["event_id"] for e in ledger.truth(SCENARIO, day, "events"))
        for fault in ledger.faults(SCENARIO, day):
            if fault.fault == "duplicate":
                expected[fault.key] += fault.detail["copies"]
    delivered = Counter(e["event_id"] for e in read_events(root))
    # late events from the last day arrive after it, in files written on that same run
    assert delivered == expected
    faults = Counter(f.fault for d in ledger.days(SCENARIO) for f in ledger.faults(SCENARIO, d))
    assert faults["duplicate"] > 0 and faults["delay"] > 0


def test_late_events_arrive_in_a_later_partition(shop, tmp_path):
    ledger, root = simulate(shop, tmp_path)
    for day in ledger.days(SCENARIO):
        for fault in ledger.faults(SCENARIO, day):
            if fault.fault == "delay":
                folder = root / f"dt={fault.detail['arrives']}" / "hour=00"
                ids = {e["event_id"] for e in read_events(folder)}
                assert fault.key in ids


def test_rerunning_a_day_rewrites_identical_files(shop, tmp_path):
    _, root = simulate(shop, tmp_path, days=1)
    before = {p: p.read_bytes() for p in root.rglob("*.json.gz")}
    simulate(shop, tmp_path, days=1)
    after = {p: p.read_bytes() for p in root.rglob("*.json.gz")}
    assert before == after


def test_sessions_are_not_written_as_events(shop, tmp_path):
    sink = FileSink(tmp_path)
    sink.write("sessions", [{"session_id": "s"}], DAY)
    assert list(tmp_path.rglob("*")) == []


def test_lake_landing_gets_the_same_files_as_a_folder(shop, tmp_path):
    """StoreSink lands in the lake's raw zone exactly what FileSink writes locally."""
    from dataplat.lake import LocalStore
    from retail.clickstream import StoreSink

    folder, lake = tmp_path / "folder", LocalStore(tmp_path / "lake" / "raw" / "clickstream")
    for sink in (FileSink(folder), StoreSink(lake)):
        simulate_day(Clickstream(shop), DAY, base_seed=1, ledger=TruthLedger(tmp_path / "l"),
                     sink=sink, faults=FAULTS)  # fmt: skip
    local = {p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*.json.gz")}
    landed = {k: lake.get(k) for k in lake.list()}
    assert local and local == landed


def test_memory_sink_gets_all_events_without_faults(shop):
    sink = MemorySink()
    result = simulate_day(Clickstream(shop), DAY, base_seed=1,
                          ledger=TruthLedger("/tmp/unused-ledger"), sink=sink)  # fmt: skip
    assert len(sink.received[("events", DAY)]) == result.truth_counts["events"]


# --- With the store replay ------------------------------------------------------------


@pytest.mark.postgres
def test_replay_writes_clickstream_matching_new_orders(database_url, olist, olist_dir, tmp_path):
    run(olist_dir, database_url, TODAY, REPLAY_DAYS, seed=2026, reset=True)
    with psycopg.connect(database_url, autocommit=True) as conn:
        results = replay_days(
            conn, olist, TruthLedger(tmp_path / "ledger"), days=REPLAY_DAYS,
            clickstream_dir=tmp_path / "clicks", clickstream_scale=1.0,
        )  # fmt: skip
        replayed = conn.execute(
            "SELECT order_id FROM shop.orders WHERE purchased_at >= %s",
            (datetime.combine(make_plan(olist["orders"], TODAY, REPLAY_DAYS).replay_start,
                              datetime.min.time()),),
        ).fetchall()  # fmt: skip
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")

    assert all(r.clickstream is not None for r in results)
    purchases = sorted({e["order_id"] for e in read_events(tmp_path / "clicks")
                        if e["event_type"] == "purchase"})  # fmt: skip
    assert purchases == sorted(r[0] for r in replayed)


def test_from_olist_shifts_like_the_store(olist):
    plan = make_plan(olist["orders"], TODAY, REPLAY_DAYS)
    scenario = Clickstream.from_olist(olist, plan.offset.days)
    o3_day = (datetime(2018, 2, 10, 14) + plan.offset).date()
    purchases = [e for e in generate(scenario, o3_day)["events"] if e["event_type"] == "purchase"]
    assert [e["order_id"] for e in purchases] == ["o3"]
