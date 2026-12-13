"""End to end: replay the store and clickstream, ingest into bronze, build silver
and gold with dbt, then check both against the store and the truth ledger."""

import json
import os
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import duckdb
import psycopg
import pytest

from dataplat.lake import LocalStore
from dataplat.state import LocalState
from desim import TruthLedger
from retail.backfill import run
from retail.compact import compact_all
from retail.extract import extract_all, load_config
from retail.load_bronze import load_all
from retail.replay import replay_days

DBT_DIR = Path(__file__).parents[1] / "dbt"
TODAY = date(2026, 12, 5)
REPLAY_DAYS = 30


def dbt(args: list[str], env: dict[str, str]) -> None:
    from dbt.cli.main import dbtRunner

    old = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        result = dbtRunner().invoke(
            [*args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
        )
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    assert result.success, result.exception


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("set TEST_DATABASE_URL to run Postgres tests")
    import sys

    sys.path.insert(0, str(Path(__file__).parent))
    from olist_fixture import write_fixture

    from retail.olist import load_olist

    root = tmp_path_factory.mktemp("silver")
    olist_dir = write_fixture(root / "olist")
    olist = load_olist(olist_dir)
    run(olist_dir, url, TODAY, REPLAY_DAYS, seed=2026, reset=True)

    lake, state = LocalStore(root / "lake"), LocalState(root / "state")
    ledger = TruthLedger(root / "ledger")
    config = {name: replace(cfg, lag_seconds=0) for name, cfg in load_config().items()}
    with psycopg.connect(url, autocommit=True) as conn:
        extract_all(conn, state, lake, config=config)
        for _ in range(REPLAY_DAYS):  # extract after every day, like a daily pipeline
            replay_days(conn, olist, ledger, 1, clickstream_dir=root / "raw",
                        clickstream_scale=1.0)  # fmt: skip
            extract_all(conn, state, lake, config=config)
        # The application soft-deletes one order with its items and payments:
        # silver keeps the rows, flagged; the gold facts leave them out.
        deleted_order = conn.execute(
            "SELECT order_id FROM shop.orders o WHERE order_id NOT IN ('o1', 'o2') "
            "AND EXISTS (SELECT 1 FROM shop.order_items i WHERE i.order_id = o.order_id) "
            "AND EXISTS (SELECT 1 FROM shop.payments p WHERE p.order_id = o.order_id) "
            "ORDER BY order_id LIMIT 1"
        ).fetchone()[0]
        for table in ("orders", "order_items", "payments"):
            conn.execute(
                f"UPDATE shop.{table} SET deleted_at = now() WHERE order_id = %s",
                (deleted_order,),
            )
        extract_all(conn, state, lake, config=config)
        store = {
            "deleted_order": deleted_order,
            "live_orders": conn.execute(
                "SELECT count(*) FROM shop.orders WHERE deleted_at IS NULL"
            ).fetchone()[0],
            "orders": conn.execute("SELECT order_id, status FROM shop.orders").fetchall(),
            "counts": {
                t: conn.execute(f"SELECT count(*) FROM shop.{t}").fetchone()[0]
                for t in (
                    "zip_codes",
                    "customers",
                    "sellers",
                    "products",
                    "orders",
                    "order_items",
                    "payments",
                    "reviews",
                    "order_status_history",
                )
            },
            "prices": conn.execute("SELECT product_id, list_price FROM shop.products").fetchall(),
            "revenue": conn.execute(
                "SELECT sum(i.price), "
                "sum(i.price + i.freight_value) FILTER "
                "(WHERE o.status NOT IN ('canceled', 'unavailable')) "
                "FROM shop.order_items i JOIN shop.orders o USING (order_id) "
                "WHERE i.deleted_at IS NULL AND o.deleted_at IS NULL"
            ).fetchone(),
            "vouchers": conn.execute(
                "SELECT sum(p.amount) FROM shop.payments p JOIN shop.orders o USING (order_id) "
                "WHERE p.payment_type = 'voucher' AND p.deleted_at IS NULL AND o.deleted_at IS NULL"
            ).fetchone()[0],
            "people": conn.execute(
                "SELECT count(DISTINCT c.customer_unique_id) FROM shop.customers c "
                "JOIN shop.orders o USING (customer_id) WHERE o.deleted_at IS NULL"
            ).fetchone()[0],
        }
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")
    compact_all(LocalStore(root / "raw"), lake)
    load_all(lake)
    store["lake"] = root / "lake"

    warehouse = root / "warehouse" / "retail.duckdb"
    warehouse.parent.mkdir()
    env = {
        "LAKE_PATH": str(root / "lake"),
        "WAREHOUSE_PATH": str(warehouse),
        "DBT_TARGET_PATH": str(root / "target"),
        "DBT_LOG_PATH": str(root / "logs"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    dbt(["build"], env)
    store["warehouse"] = warehouse
    # same process as dbt, which keeps the file open: connect with the same (default) settings
    with duckdb.connect(str(warehouse)) as con:
        yield con, store, ledger


def rows(con, sql):
    return con.execute(sql).fetchall()


SILVER_FOR = {
    "zip_codes": "silver_zip_codes", "customers": "silver_customers",
    "sellers": "silver_sellers", "products": "silver_products",
    "orders": "silver_orders", "order_items": "silver_order_items", "payments": "silver_payments",
    "reviews": "silver_reviews", "order_status_history": "silver_order_status_history",
}  # fmt: skip


@pytest.mark.postgres
def test_silver_has_exactly_one_row_per_store_row(built):
    con, store, _ = built
    for table, model in SILVER_FOR.items():
        assert rows(con, f"SELECT count(*) FROM silver.{model}")[0][0] == store["counts"][table]


@pytest.mark.postgres
def test_silver_orders_have_their_latest_status(built):
    con, store, _ = built
    assert sorted(rows(con, "SELECT order_id, status FROM silver.silver_orders")) == sorted(
        store["orders"]
    )


@pytest.mark.postgres
def test_current_prices_match_the_store(built):
    con, store, _ = built
    assert sorted(rows(con, "SELECT product_id, list_price FROM silver.silver_products")) == sorted(
        store["prices"]
    )


@pytest.mark.postgres
def test_price_history_has_one_version_per_ledger_change(built):
    con, _, ledger = built
    changes: dict[str, int] = {}
    for day in ledger.days("retail"):
        for change in ledger.truth("retail", day, "price_changes"):
            changes[change["product_id"]] = changes.get(change["product_id"], 0) + 1
    versions = dict(rows(con, "SELECT product_id, count(*) FROM silver.silver_products_history "
                              "GROUP BY 1"))  # fmt: skip
    assert versions == {p: 1 + changes.get(p, 0) for p in versions}


@pytest.mark.postgres
def test_events_and_sessions_match_the_ledger_exactly(built):
    con, _, ledger = built
    truth_events, truth_sessions = set(), {}
    for day in ledger.days("retail-clickstream"):
        truth_events |= {e["event_id"] for e in ledger.truth("retail-clickstream", day, "events")}
        for s in ledger.truth("retail-clickstream", day, "sessions"):
            truth_sessions[s["session_id"]] = s["converting"]
    silver_events = {
        r[0] for r in rows(con, "SELECT event_id FROM silver.silver_clickstream_events")
    }
    assert silver_events == truth_events
    sessions = dict(rows(con, "SELECT session_id, purchased FROM silver.silver_sessions"))
    assert sessions == truth_sessions


@pytest.mark.postgres
def test_duplicates_and_late_events_were_present_and_handled(built):
    con, _, ledger = built
    faults = [f for d in ledger.days("retail-clickstream")
              for f in ledger.faults("retail-clickstream", d)]  # fmt: skip
    duplicated = {f.key for f in faults if f.fault == "duplicate"}
    delayed = {f.key for f in faults if f.fault == "delay"}
    flagged = dict(
        rows(
            con,
            "SELECT event_id, copies_delivered FROM silver.silver_clickstream_events "
            "WHERE copies_delivered > 1",
        )
    )
    late = {r[0] for r in rows(con, "SELECT event_id FROM silver.silver_clickstream_events "
                                    "WHERE is_late")}  # fmt: skip
    assert set(flagged) == duplicated
    # an event delayed past the last replayed day never arrives, so it can't be flagged late
    assert late <= delayed and late


@pytest.mark.postgres
def test_purchase_events_match_orders_placed_during_the_replay(built):
    con, _, ledger = built
    placed = {
        o["order_id"]
        for day in ledger.days("retail")
        for o in ledger.truth("retail", day, "orders")
        if o["purchased_at"].startswith(day.isoformat())  # new that day, not a status change
    }
    purchases = {
        r[0]
        for r in rows(
            con,
            "SELECT order_id FROM silver.silver_clickstream_events WHERE event_type = 'purchase'",
        )
    }
    assert purchases == placed


@pytest.mark.postgres
def test_gold_revenue_follows_the_definitions(built):
    """GMV counts every item placed; net revenue adds freight and drops canceled orders."""
    con, store, _ = built
    gmv, net = rows(con, "SELECT sum(gmv), sum(net_revenue) FROM gold.fact_order_items")[0]
    assert (gmv, net) == store["revenue"]
    assert net != gmv  # the two numbers really answer different questions


@pytest.mark.postgres
def test_gold_voucher_spend_matches_the_store(built):
    con, store, _ = built
    orders = rows(con, "SELECT sum(voucher_amount) FROM gold.fact_order_fulfillment")[0][0]
    assert orders == store["vouchers"] and orders > 0


@pytest.mark.postgres
def test_every_sale_uses_the_list_price_in_effect_when_it_was_placed(built):
    """Point-in-time join: rebuild each product's price timeline from the ledger."""
    con, store, ledger = built
    changes: dict[str, list[tuple[datetime, Decimal, Decimal]]] = {}
    for day in ledger.days("retail"):
        for c in ledger.truth("retail", day, "price_changes"):
            old, new = Decimal(str(c["old_price"])), Decimal(str(c["new_price"]))
            changes.setdefault(c["product_id"], []).append((as_naive(c["changed_at"]), old, new))
    original = dict(store["prices"])  # never changed: today's price is the original
    for product_id, timeline in changes.items():
        timeline.sort()
        original[product_id] = timeline[0][1]  # the price before the first change

    def expected(product_id: str, at: datetime) -> Decimal:
        price = original[product_id]
        for changed_at, _, new in changes.get(product_id, []):
            if changed_at <= at:
                price = new
        return price

    sales = rows(
        con,
        "SELECT p.product_id, f.purchased_at, f.list_price_at_purchase "
        "FROM gold.fact_order_items f JOIN gold.dim_product p USING (product_key)",
    )
    assert sales
    assert all(Decimal(str(price)) == expected(pid, at) for pid, at, price in sales)
    # the replay changed prices, so at least one product has several versions
    assert rows(con, "SELECT count(*) FROM gold.dim_product WHERE NOT is_current")[0][0] > 0


@pytest.mark.postgres
def test_gold_customers_are_people_not_order_ids(built):
    con, store, _ = built
    assert rows(con, "SELECT count(*) FROM gold.dim_customer")[0][0] == store["people"]


@pytest.mark.postgres
def test_gold_has_one_fulfillment_row_and_one_session_row_each(built):
    con, store, _ = built
    orders = rows(con, "SELECT count(*) FROM gold.fact_order_fulfillment")[0][0]
    assert orders == store["live_orders"]
    sessions = rows(con, "SELECT count(*) FROM gold.fact_sessions")[0][0]
    assert sessions == rows(con, "SELECT count(*) FROM silver.silver_sessions")[0][0]


@pytest.mark.postgres
def test_soft_deleted_orders_stay_in_silver_but_leave_the_gold_facts(built):
    con, store, _ = built
    order = store["deleted_order"]
    flagged = "SELECT bool_and(is_deleted) FROM silver.{} WHERE order_id = ?"
    for model in ("silver_orders", "silver_order_items", "silver_payments"):
        assert con.execute(flagged.format(model), [order]).fetchone()[0] is True
    for fact in ("fact_order_items", "fact_order_fulfillment", "bi_orders"):
        assert rows(con, f"SELECT count(*) FROM gold.{fact} WHERE order_id = '{order}'") == [(0,)]


@pytest.mark.postgres
def test_durations_are_empty_until_the_milestone(built):
    """Not delivered yet means no delivery time, not 0 days."""
    con, _, _ = built
    open_orders = rows(
        con,
        "SELECT count(*), count(days_to_deliver) FROM gold.fact_order_fulfillment "
        "WHERE delivered_at IS NULL",
    )[0]
    assert open_orders[0] > 0 and open_orders[1] == 0


@pytest.mark.postgres
def test_distances_use_the_zip_code_locations(built):
    """São Paulo to Campinas is about 80 km, to Curitiba about 340 km."""
    con, _, _ = built
    by_order = dict(rows(con, "SELECT order_id, max_distance_km FROM gold.fact_order_fulfillment"))
    assert 60 < by_order["o2"] < 100  # são paulo customer, campinas seller
    assert 300 < by_order["o1"] < 380  # two sellers: the farthest is curitiba
    located = rows(con, "SELECT count(*) FROM silver.silver_zip_codes")[0][0]
    assert located == 5  # the point outside Brazil is dropped; recife has none


def as_naive(value: str | datetime) -> datetime:
    ts = datetime.fromisoformat(value) if isinstance(value, str) else value
    return ts.replace(tzinfo=None)


GOLD_MODELS = {
    "dim_date", "dim_customer", "dim_seller", "dim_product", "dim_channel",
    "fact_order_items", "fact_order_fulfillment", "fact_sessions",
    "agg_daily_sales", "agg_funnel_daily",
    "bi_orders", "bi_sales_daily", "bi_funnel_daily", "bi_customers",
}  # fmt: skip


@pytest.mark.postgres
def test_silver_builds_before_any_web_traffic(built, tmp_path):
    """A lake with store data but no clickstream day yet (a fresh pipeline, an
    outage) builds an empty events table instead of failing."""
    import shutil

    _, store, _ = built
    lake = tmp_path / "lake"
    shutil.copytree(store["lake"] / "bronze" / "rds", lake / "bronze" / "rds")
    warehouse = tmp_path / "empty.duckdb"
    env = {
        "LAKE_PATH": str(lake),
        "WAREHOUSE_PATH": str(warehouse),
        "DBT_TARGET_PATH": str(tmp_path / "target"),
        "DBT_LOG_PATH": str(tmp_path / "logs"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    dbt(["run", "--select", "silver_clickstream_events", "silver_sessions"], env)
    with duckdb.connect(str(warehouse)) as con:  # same settings as dbt, which keeps it open
        assert rows(con, "SELECT count(*) FROM silver.silver_clickstream_events") == [(0,)]
        assert rows(con, "SELECT count(*) FROM silver.silver_sessions") == [(0,)]


@pytest.fixture(scope="module")
def bi_snapshot(built, tmp_path_factory):
    """The BI snapshot of this warehouse. The test process already has the
    warehouse open (DuckDB won't attach it twice), so snapshot a copy."""
    import shutil

    from retail.bi import snapshot

    con, store, _ = built
    con.execute("CHECKPOINT")
    root = tmp_path_factory.mktemp("bi")
    shutil.copy(store["warehouse"], root / "copy.duckdb")
    counts = snapshot(root / "copy.duckdb", root / "retail.duckdb")
    return root / "retail.duckdb", counts


@pytest.mark.postgres
def test_the_bi_snapshot_holds_every_gold_table(built, bi_snapshot):
    con, _, _ = built
    path, counts = bi_snapshot
    gold = dict(rows(con, "SELECT table_name, estimated_size FROM duckdb_tables() "
                          "WHERE schema_name = 'gold'"))  # fmt: skip
    in_gold = {t: n for t, n in counts.items() if not t.startswith("data_ops.")}
    assert set(in_gold) == set(gold)
    for table, count in in_gold.items():
        assert count == rows(con, f"SELECT count(*) FROM gold.{table}")[0][0], table
    # and the monitoring tables, empty without a lake to copy them from
    assert {t: n for t, n in counts.items() if t not in in_gold} == {
        "data_ops.retail_step_details": 0, "data_ops.retail_executions": 0,
        "data_ops.retail_test_results": 0, "data_ops.platform_costs": 0,
    }  # fmt: skip
    assert not path.with_suffix(".tmp").exists()  # written aside, then renamed into place


@pytest.mark.postgres
def test_every_measure_runs_and_the_headline_numbers_match_gold(built, bi_snapshot):
    """Each measure's Superset SQL runs on its table; the headline ones equal
    numbers computed independently (from the store, or straight from gold)."""
    from retail.bi import load_spec

    _, store, _ = built
    spec = load_spec(BI_DIR)
    with duckdb.connect(str(bi_snapshot[0]), read_only=True) as con:
        value = {}
        for name, measure in spec.measures.items():
            dataset = spec.datasets[measure["dataset"]]
            schema = "data_ops" if dataset.get("schema") == "ops" else "gold"
            query = f"SELECT {measure['superset']} FROM {schema}.{dataset['table']}"
            value[name] = con.execute(query).fetchone()[0]
        on_time = rows(
            con,
            "SELECT avg(CASE WHEN is_late THEN 0.0 ELSE 1.0 END) "
            "FROM gold.fact_order_fulfillment WHERE is_delivered",
        )[0][0]
        sessions = rows(con, "SELECT count(*) FROM gold.fact_sessions")[0][0]
    assert value["gmv"] == value["order_gmv"] == store["revenue"][0]
    assert value["net_revenue"] == store["revenue"][1]
    assert value["orders"] == store["live_orders"]
    assert value["order_voucher_spend"] == store["vouchers"]
    assert value["customers"] == store["people"]
    assert value["sessions"] == sessions
    assert value["on_time_rate"] == pytest.approx(on_time)


@pytest.mark.postgres
def test_the_superset_bundle_is_complete_and_consistent(bi_snapshot):
    """Every chart's measures exist on its dataset, every column a chart uses
    exists in its table, and every dashboard points at charts in the bundle."""
    from retail.bi import bundle_files, load_spec

    spec = load_spec(BI_DIR)
    files = bundle_files(spec, bi_snapshot[0], "duckdb:////app/bi/retail.duckdb")
    datasets = {f["uuid"]: f for p, f in files.items() if "/datasets/" in p}
    charts = {f["uuid"]: f for p, f in files.items() if "/charts/" in p}
    dashboards = [f for p, f in files.items() if "/dashboards/" in p]
    assert files["retail_bi/metadata.yaml"]["type"] == "assets"  # imported with overwrite
    assert len(datasets) == 7 and len(charts) == len(spec.charts) and len(dashboards) == 6
    for chart in charts.values():
        dataset = datasets[chart["dataset_uuid"]]
        metrics = {m["metric_name"] for m in dataset["metrics"]}
        columns = {c["column_name"] for c in dataset["columns"]}
        params = chart["params"]
        used = params.get("metrics") or [params["metric"]]
        assert set(used) <= metrics, chart["slice_name"]
        wanted = {params.get("x_axis"), *params.get("groupby", [])} - {None}
        assert wanted <= columns, chart["slice_name"]
    for dashboard in dashboards:
        for item in dashboard["position"].values():
            if isinstance(item, dict) and item.get("type") == "CHART":
                assert item["meta"]["uuid"] in charts
        for flt in dashboard["metadata"]["native_filter_configuration"]:
            for target in flt["targets"]:
                if target:
                    assert target["datasetUuid"] in datasets


BI_DIR = Path(__file__).resolve().parents[1] / "bi"


def test_dbt_project_parses_without_a_lake(tmp_path):
    """The project compiles on its own (no database needed), e.g. in CI linting."""
    env = {
        "LAKE_PATH": str(tmp_path / "lake"),
        "WAREHOUSE_PATH": str(tmp_path / "w.duckdb"),
        "DBT_TARGET_PATH": str(tmp_path / "target"),
        "DBT_LOG_PATH": str(tmp_path / "logs"),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    dbt(["parse"], env)
    manifest = json.loads((tmp_path / "target" / "manifest.json").read_text())
    models = {n["name"] for n in manifest["nodes"].values() if n["resource_type"] == "model"}
    assert set(SILVER_FOR.values()) | {"silver_clickstream_events", "silver_sessions",
                                       "silver_products_history"} <= models  # fmt: skip
    assert models >= GOLD_MODELS


@pytest.mark.postgres
def test_dbt_steps_come_from_the_real_run_results(built):
    """Every model and seed of the build is a step, with the lake or warehouse tables it read."""
    from dataplat import ops
    from retail.ops import lake_inputs

    con, store, _ = built
    target = store["lake"].parent / "target"
    steps = ops.dbt_steps(json.loads((target / "run_results.json").read_text()),
                          json.loads((target / "manifest.json").read_text()),
                          lake_inputs=lake_inputs)  # fmt: skip
    built_tables = {(s, t) for s, t in con.execute(
        "SELECT table_schema, table_name FROM information_schema.tables "
        "WHERE table_schema IN ('silver', 'gold', 'reference')").fetchall()}  # fmt: skip
    assert {(s.target[1], s.target[2]) for s in steps} == built_tables
    assert {s.status for s in steps} == {"success"}
    by_name = {s.target[2]: s for s in steps}
    assert by_name["silver_orders"].inputs == [("bronze", "retail_lake", "bronze_orders")]
    assert ("bronze", "retail_lake", "bronze_clickstream") in by_name[
        "silver_clickstream_events"].inputs  # fmt: skip
    assert ("silver", "silver", "silver_orders") in by_name["fact_order_fulfillment"].inputs
    assert all(s.started_at and s.ended_at for s in steps)


@pytest.mark.postgres
def test_gold_reconciles_with_the_ledger_on_every_replayed_day(built):
    """The quality gate's ledger reconciliation passes on a correct build, day after day."""
    from retail import quality

    con, store, ledger = built
    assert quality.latest_day(ledger.root) == max(ledger.days("retail"))
    # the test soft-deleted one order behind the simulator's back: gold rightly drops it
    deleted = next(d for d in ledger.days("retail") for o in ledger.truth("retail", d, "orders")
                   if o["order_id"] == store["deleted_order"])  # fmt: skip
    days = [d for d in ledger.days("retail") if d != deleted]
    checks = [c for day in days for c in quality.reconciliation(con, ledger.root, day)]
    on_deleted_day = {c.name: c.status for c in quality.reconciliation(con, ledger.root, deleted)}
    assert on_deleted_day["reconcile_orders"] == "fail"  # and the check notices
    assert {c.name for c in checks} == {"reconcile_orders", "reconcile_gmv", "reconcile_payments"}
    assert [(c.checked_day, c.name, c.message) for c in checks if c.status != "pass"] == []
    orders = sum(int(c.observed) for c in checks if c.name == "reconcile_orders")
    gmv = sum(Decimal(c.observed) for c in checks if c.name == "reconcile_gmv")
    assert orders > 0 and gmv > 0


@pytest.mark.postgres
def test_freshness_passes_when_gold_is_current_and_names_the_tables_that_lag(built):
    from retail import quality

    con, _, ledger = built
    expected = quality.expected_days(ledger.root)
    assert all(expected.values()), expected
    current = quality.freshness(con, expected)
    assert [(c.name, c.message) for c in current if c.status != "pass"] == []

    # the ledger ran on three more days, with sales and visits; gold didn't
    later = {source: day + timedelta(days=3) for source, day in expected.items()}
    behind = quality.freshness(con, later)
    errors = {f"freshness_{f.table}" for f in quality.FRESHNESS if f.severity == "error"}
    warnings = {f"freshness_{f.table}" for f in quality.FRESHNESS if f.severity == "warn"}
    assert {c.name for c in behind if c.status == "fail"} == errors
    assert {c.name for c in behind if c.status == "warn"} == warnings
    assert all("3 day(s) behind the ledger's last" in c.message for c in behind)


def test_the_tables_payments_reads_are_under_an_enforced_contract():
    """Retail's data products for payments: dbt fails the build if one drifts."""
    import yaml

    spec = yaml.safe_load((DBT_DIR / "models/silver/_silver.yml").read_text())
    models = {m["name"]: m for m in spec["models"]}
    for name in ("silver_orders", "silver_payments"):
        model = models[name]
        assert model["config"]["contract"] == {"enforced": True}, name
        assert "payments" in model["config"]["meta"]["consumers"]
        assert all(c.get("data_type") for c in model["columns"]), name
