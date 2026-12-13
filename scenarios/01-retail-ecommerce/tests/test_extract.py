import gzip
import io
import json
import threading
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import boto3
import polars as pl
import psycopg
import pytest
from moto import mock_aws

from dataplat.lake import LocalStore, MissingInfrastructure, S3Store, open_store
from dataplat.state import DynamoState, LocalState, LockedError, OwnershipError, open_state
from desim import TruthLedger
from retail.backfill import run
from retail.extract import TableConfig, extract_all, extract_table, load_config
from retail.load_bronze import load_all, load_run
from retail.replay import replay_days

TODAY = date(2026, 12, 5)


# --- Config -----------------------------------------------------------------------


def test_packaged_config_covers_every_store_table():
    config = load_config()
    assert set(config) == {
        "zip_codes", "customers", "sellers", "products", "orders", "order_items",
        "payments", "reviews", "order_status_history",
    }  # fmt: skip
    assert config["order_items"].primary_key == ["order_id", "order_item_id"]
    assert all(c.watermark_column == "updated_at" for c in config.values())


def test_table_settings_override_defaults():
    config = load_config(
        "[defaults]\nlag_seconds = 30\n[tables.t]\nprimary_key = ['id']\nlag_seconds = 5\n"
    )
    assert config["t"].lag == timedelta(seconds=5)


# --- Lake stores ------------------------------------------------------------------


@pytest.fixture
def aws(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    with mock_aws():
        yield


@pytest.fixture(params=["local", "s3"])
def store(request, tmp_path, aws):
    if request.param == "local":
        return LocalStore(tmp_path / "lake")
    return open_store("s3://lake/bronze", create=True)  # stands in for Terraform


def test_store_round_trip_and_listing(store):
    store.put("a/b/one.txt", b"1")
    store.put("a/two.txt", b"2")
    store.put("c/three.txt", b"3")
    assert store.get("a/b/one.txt") == b"1"
    assert store.exists("a/two.txt") and not store.exists("a/missing.txt")
    assert store.list("a/") == ["a/b/one.txt", "a/two.txt"]
    assert store.list() == ["a/b/one.txt", "a/two.txt", "c/three.txt"]


def test_local_store_rejects_keys_outside_its_root(tmp_path):
    with pytest.raises(ValueError):
        LocalStore(tmp_path).put("../escape.txt", b"x")


def test_s3_bucket_creation_is_idempotent(aws):
    open_store("s3://lake", create=True)
    open_store("s3://lake", create=True)
    assert [b["Name"] for b in boto3.client("s3").list_buckets()["Buckets"]] == ["lake"]


def test_the_pipeline_never_creates_infrastructure_on_its_own(aws):
    """Buckets and tables are Terraform's: a missing one is a clear error, not
    something the pipeline quietly creates."""
    with pytest.raises(MissingInfrastructure, match="make infra-up"):
        open_store("s3://not-created")
    with pytest.raises(MissingInfrastructure, match="make infra-up"):
        open_state("dynamodb://not_created")
    assert boto3.client("s3").list_buckets()["Buckets"] == []
    assert boto3.client("dynamodb").list_tables()["TableNames"] == []

    boto3.client("s3").create_bucket(Bucket="made-by-terraform")
    assert isinstance(open_store("s3://made-by-terraform/bronze"), S3Store)


def test_unknown_urls_are_rejected():
    with pytest.raises(ValueError):
        open_store("ftp://nope")
    with pytest.raises(ValueError):
        open_state("redis://nope")


# --- Watermark state --------------------------------------------------------------


@pytest.fixture(params=["local", "dynamodb"])
def state(request, tmp_path, aws):
    if request.param == "local":
        return LocalState(tmp_path / "state")
    return open_state("dynamodb://etl_control", create=True)  # stands in for Terraform


WM = datetime(2026, 9, 3, 12, tzinfo=UTC)


def test_first_acquire_has_no_watermark_then_commit_sets_it(state):
    assert state.acquire("orders", "run-1") is None
    state.commit("orders", "run-1", WM, rows=10)
    assert state.acquire("orders", "run-2") == WM


def test_second_run_is_locked_out(state):
    state.acquire("orders", "run-1")
    with pytest.raises(LockedError):
        state.acquire("orders", "run-2")


def test_locks_are_per_table(state):
    state.acquire("orders", "run-1")
    state.acquire("payments", "run-2")


def test_release_frees_the_lock_without_moving_the_watermark(state):
    state.acquire("orders", "run-1")
    state.commit("orders", "run-1", WM, rows=1)
    state.acquire("orders", "run-2")
    state.release("orders", "run-2")
    assert state.acquire("orders", "run-3") == WM


def test_commit_requires_owning_the_lock(state):
    state.acquire("orders", "run-1")
    with pytest.raises(OwnershipError):
        state.commit("orders", "intruder", WM, rows=1)


def test_expired_lock_can_be_taken_over(tmp_path, aws):
    for state in (
        LocalState(tmp_path / "s", lock_ttl=timedelta(seconds=-1)),
        DynamoState("expiring", client=boto3.client("dynamodb"), lock_ttl=timedelta(seconds=-1)),
    ):
        if isinstance(state, DynamoState):
            state.create_table()
        state.acquire("orders", "crashed-run")
        state.acquire("orders", "next-run")  # no LockedError: the lock had expired
        with pytest.raises(OwnershipError):
            state.commit("orders", "crashed-run", WM, rows=1)


def test_concurrent_runs_get_exactly_one_lock(tmp_path):
    state = LocalState(tmp_path / "state")
    outcomes = []

    def attempt(run_id):
        try:
            state.acquire("orders", run_id)
            outcomes.append("ok")
        except LockedError:
            outcomes.append("locked")

    threads = [threading.Thread(target=attempt, args=(f"run-{i}",)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(outcomes) == ["locked"] * 7 + ["ok"]


# --- Extraction against Postgres --------------------------------------------------


@pytest.fixture
def conn(database_url, olist_dir):
    run(olist_dir, database_url, TODAY, replay_days=30, seed=2026, reset=True)
    with psycopg.connect(database_url, autocommit=True) as conn:
        yield conn
        conn.execute("DROP SCHEMA IF EXISTS shop CASCADE")


@pytest.fixture
def lake(tmp_path):
    return LocalStore(tmp_path / "lake")


@pytest.fixture
def local_state(tmp_path):
    return LocalState(tmp_path / "state")


def no_lag(cfg: TableConfig, overlap: int = 600) -> TableConfig:
    return replace(cfg, lag_seconds=0, overlap_seconds=overlap)


def config(**overrides):
    return {name: no_lag(cfg, **overrides) for name, cfg in load_config().items()}


def read_run(lake, prefix) -> tuple[dict, pl.DataFrame | None]:
    """A run as bronze holds it: a raw prefix is loaded into bronze first."""
    if prefix.startswith("raw/"):
        prefix = load_run(lake, prefix).prefix
    manifest = json.loads(lake.get(f"{prefix}/_manifest.json"))
    frames = [pl.read_parquet(io.BytesIO(lake.get(f"{prefix}/{f}"))) for f in manifest["files"]]
    return manifest, (pl.concat(frames) if frames else None)


def bronze_keys(lake, table, key="order_id"):
    load_all(lake)
    keys = set()
    for path in lake.list(f"bronze/rds/{table}/"):
        if path.endswith("_manifest.json"):
            _, df = read_run(lake, path.rsplit("/", 1)[0])
            if df is not None:
                keys |= set(df[key].to_list())
    return keys


@pytest.mark.postgres
def test_first_run_extracts_everything_with_metadata(conn, lake, local_state):
    results = extract_all(conn, local_state, lake, config=config())
    by_table = {r.table: r for r in results}
    for table, result in by_table.items():
        count = conn.execute(f"SELECT count(*) FROM shop.{table}").fetchone()[0]
        assert result.rows == count
    manifest, df = read_run(lake, by_table["orders"].prefix)
    assert manifest["mode"] == "full" and manifest["row_count"] == 2
    assert {"_run_id", "_extracted_at", "_wm_from", "_wm_to", "_op"} <= set(df.columns)
    assert set(df["_op"]) == {"U"}


@pytest.mark.postgres
def test_second_run_only_rereads_the_overlap(conn, lake, local_state):
    extract_all(conn, local_state, lake, config=config(overlap=0))
    second = extract_all(conn, local_state, lake, config=config(overlap=0))
    assert all(r.rows == 0 for r in second)
    orders = next(r for r in second if r.table == "orders")
    columns = json.loads(lake.get(f"{orders.prefix}/_manifest.json"))["columns"]
    store = conn.execute("SELECT * FROM shop.orders LIMIT 0").description
    assert columns == [d.name for d in store]  # the catalog needs them even when empty
    assert all(json.loads(lake.get(f"{r.prefix}/_manifest.json"))["mode"] == "incremental"
               for r in second)  # fmt: skip


@pytest.mark.postgres
def test_replayed_changes_reach_bronze(conn, lake, local_state, olist, tmp_path):
    extract_all(conn, local_state, lake, config=config(overlap=0))
    replay_days(conn, olist, TruthLedger(tmp_path / "ledger"), days=30)
    results = {r.table: r for r in extract_all(conn, local_state, lake, config=config(overlap=0))}
    _, orders = read_run(lake, results["orders"].prefix)
    # o2 was delivered and o3..o5 were placed during the replay
    assert set(orders["order_id"]) == {"o2", "o3", "o4", "o5"}
    assert bronze_keys(lake, "orders") == {"o1", "o2", "o3", "o4", "o5"}


@pytest.mark.postgres
def test_all_tables_of_a_run_share_one_cutoff(conn, lake, local_state):
    results = extract_all(conn, local_state, lake, config=config())
    assert len({r.wm_to for r in results}) == 1


@pytest.mark.postgres
def test_a_transaction_is_never_split_across_tables(conn, lake, local_state, olist, tmp_path):
    """A replay day commits orders and their items together; whatever the
    cutoff, an extraction run gets both or neither."""
    extract_all(conn, local_state, lake, config=config(overlap=0))
    replay_days(conn, olist, TruthLedger(tmp_path / "ledger"), days=30)
    extract_all(conn, local_state, lake, config=config(overlap=0))
    orders, items = bronze_keys(lake, "orders"), bronze_keys(lake, "order_items")
    assert items <= orders


@pytest.mark.postgres
def test_a_commit_between_two_table_reads_waits_for_the_next_run(
    database_url, conn, lake, local_state
):
    """All tables of a run are read from one snapshot. A store transaction that
    started before the cutoff and commits after the run read orders, but before
    it read order_items, is in neither table this run: its items never arrive
    without their order. The next run's overlap picks up both."""
    tables = ["orders", "order_items"]
    extract_all(conn, local_state, lake, tables=tables, config=config(overlap=0))

    with psycopg.connect(database_url) as store:  # a store transaction, still open
        store.execute(
            "INSERT INTO shop.orders (order_id, customer_id, status, purchased_at)"
            " SELECT 'late', customer_id, 'created', purchased_at"
            " FROM shop.orders WHERE order_id = 'o1'"
        )
        store.execute(
            "INSERT INTO shop.order_items (order_id, order_item_id, product_id, seller_id,"
            " price, freight_value) SELECT 'late', order_item_id, product_id, seller_id,"
            " price, freight_value FROM shop.order_items WHERE order_id = 'o1'"
        )

        def commit_after_orders(result):
            if result.table == "orders":
                store.commit()

        first = extract_all(conn, local_state, lake, tables=tables,
                            config=config(overlap=0), on_result=commit_after_orders)  # fmt: skip

    assert [r.rows for r in first] == [0, 0]
    assert "late" not in bronze_keys(lake, "order_items")
    extract_all(conn, local_state, lake, tables=tables, config=config(overlap=600))
    assert "late" in bronze_keys(lake, "orders")
    assert "late" in bronze_keys(lake, "order_items")


@pytest.mark.postgres
def test_soft_deletes_are_flagged(conn, lake, local_state):
    extract_all(conn, local_state, lake, config=config(overlap=0))
    conn.execute("UPDATE shop.reviews SET deleted_at = now() WHERE review_id = 'r1'")
    result = extract_all(conn, local_state, lake, tables=["reviews"], config=config(overlap=0))[0]
    _, df = read_run(lake, result.prefix)
    assert df.select("review_id", "_op").rows() == [("r1", "D")]


@pytest.mark.postgres
def test_pagination_returns_every_row_exactly_once(conn, lake, local_state):
    cfg = replace(no_lag(load_config()["order_status_history"]), chunk_rows=2)
    result = extract_table(conn, cfg, local_state, lake)
    manifest, df = read_run(lake, result.prefix)
    total = conn.execute("SELECT count(*) FROM shop.order_status_history").fetchone()[0]
    assert len(manifest["files"]) == (total + 1) // 2
    assert sorted(df["id"]) == list(range(1, total + 1))


@pytest.mark.postgres
def test_crash_before_manifest_leaves_watermark_and_lock_clean(conn, lake, local_state):
    class Flaky(LocalStore):
        def put(self, key, data):
            if key.endswith("_manifest.json"):
                raise OSError("disk full")
            super().put(key, data)

    flaky = Flaky(lake.root)
    cfg = no_lag(load_config()["orders"])
    with pytest.raises(OSError):
        extract_table(conn, cfg, local_state, flaky)
    assert local_state.get("orders").get("watermark") is None
    assert local_state.get("orders").get("lock_owner") is None
    retry = extract_table(conn, cfg, local_state, lake)
    assert retry.rows == 2 and retry.wm_from.year == 1970


@pytest.mark.postgres
def test_late_commit_is_missed_without_overlap_and_caught_with_it(database_url, conn, lake,
                                                                  local_state):  # fmt: skip
    """The classic watermark bug: a slow transaction commits a row stamped earlier
    than the watermark another run has already saved."""
    for overlap, expect_caught in ((0, False), (600, True)):
        state = LocalState(lake.root.parent / f"state-{overlap}")
        cfg = no_lag(load_config()["orders"], overlap=overlap)
        extract_table(conn, cfg, state, lake)  # baseline

        with psycopg.connect(database_url) as slow:  # a transaction that commits late
            slow.execute(
                "UPDATE shop.orders SET status = 'canceled' WHERE order_id = 'o2'"
            )  # updated_at = this transaction's start time
            extract_table(conn, cfg, state, lake)  # runs before the commit: can't see it
            slow.commit()

        result = extract_table(conn, cfg, state, lake)
        _, df = read_run(lake, result.prefix)
        caught = df is not None and "o2" in set(df["order_id"])
        assert caught is expect_caught
        conn.execute("UPDATE shop.orders SET status = 'shipped' WHERE order_id = 'o2'")


@pytest.mark.postgres
def test_extraction_works_on_s3_and_dynamodb(conn, aws):
    lake = open_store("s3://retail-lake", create=True)
    state = open_state("dynamodb://etl_control", create=True)
    results = extract_all(conn, state, lake, tables=["orders"], config=config())
    assert isinstance(lake, S3Store)
    manifest, df = read_run(lake, results[0].prefix)
    assert manifest["row_count"] == 2 == df.height
    assert state.get("orders")["rows_last_run"] == "2"


@pytest.mark.postgres
def test_unknown_tables_are_rejected(conn, lake, local_state):
    with pytest.raises(ValueError):
        extract_all(conn, local_state, lake, tables=["nope"])


@pytest.mark.postgres
def test_raw_is_untouched_json_lines_with_types_in_the_manifest(conn, lake, local_state):
    result = extract_all(conn, local_state, lake, tables=["orders"], config=config())[0]
    assert result.prefix.startswith("raw/rds/orders/")
    manifest = json.loads(lake.get(f"{result.prefix}/_manifest.json"))
    assert manifest["format"] == "jsonl.gz" and manifest["files"] == ["part-0000.jsonl.gz"]
    lines = gzip.decompress(lake.get(f"{result.prefix}/part-0000.jsonl.gz")).splitlines()
    rows = [json.loads(line) for line in lines]
    assert {r["order_id"] for r in rows} == {"o1", "o2"}
    assert "_run_id" not in rows[0]  # raw holds the store's columns only
    assert not lake.list("bronze/")  # bronze is a separate step


@pytest.mark.postgres
def test_bronze_types_match_the_store(conn, lake, local_state):
    """Raw JSON goes back to the exact types Postgres returned: decimals, time zones, nulls."""
    result = extract_all(conn, local_state, lake, tables=["order_items"], config=config())[0]
    _, df = read_run(lake, result.prefix)
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM shop.order_items ORDER BY order_id, order_item_id")
        columns = [d.name for d in cur.description]
        expected = pl.DataFrame(cur.fetchall(), schema=columns, orient="row",
                                infer_schema_length=None)  # fmt: skip
    got = df.drop("_run_id", "_extracted_at", "_wm_from", "_wm_to", "_op").sort(
        "order_id", "order_item_id"
    )
    assert got.schema == expected.schema
    assert got.equals(expected)


@pytest.mark.postgres
def test_loading_bronze_is_idempotent_and_rebuildable_from_raw(conn, lake, local_state):
    extract_all(conn, local_state, lake, config=config())
    first = load_all(lake)
    assert first and all(r.status == "loaded" for r in first)
    assert all(r.status == "already loaded" for r in load_all(lake))

    for key in lake.list("bronze/rds/"):  # lose bronze entirely
        lake.delete(key)
    rebuilt = load_all(lake)  # no database needed
    assert [(r.table, r.rows) for r in rebuilt] == [(r.table, r.rows) for r in first]


@pytest.mark.postgres
def test_a_crash_mid_load_is_redone_next_time(conn, lake, local_state):
    result = extract_all(conn, local_state, lake, tables=["orders"], config=config())[0]

    class Flaky(LocalStore):
        def put(self, key, data):
            if key.startswith("bronze/") and key.endswith("_manifest.json"):
                raise OSError("disk full")
            super().put(key, data)

    with pytest.raises(OSError):
        load_run(Flaky(lake.root), result.prefix)
    assert load_run(lake, result.prefix).status == "loaded"


@pytest.mark.postgres
def test_every_hop_is_recorded_for_the_operations_monitor(conn, database_url, tmp_path,
                                                          monkeypatch):  # fmt: skip
    from dataplat import ops
    from retail import load_bronze
    from retail.extract import main as extract_main

    url = f"file://{tmp_path / 'lake'}"
    monkeypatch.setenv("DATAPLAT_EXECUTION_ID", "make-1")
    extract_main(["--database-url", database_url, "--lake", url,
                  "--state", f"file://{tmp_path / 'state'}"])  # fmt: skip
    load_bronze.main(["--lake", url])
    lake = LocalStore(tmp_path / "lake")
    steps = ops.read_steps(lake, ops.step_keys(lake, execution_id="make-1"))
    tables = set(load_config())
    extract = steps.filter(pl.col("task") == "extract")
    assert set(extract["table_name"]) == {f"raw_{t}" for t in tables}
    assert set(extract["source_schema"]) == {"shop"} and set(extract["status"]) == {"success"}
    for row in extract.iter_rows(named=True):
        manifest = json.loads(lake.get(
            f"raw/rds/{row['source_table']}/{row['partition']}/run_id={row['run_id']}/_manifest.json"
        ))  # fmt: skip
        assert row["rows_out"] == manifest["row_count"] and row["bytes_out"] == manifest["bytes"]
        assert row["watermark_to"] is not None
    loaded = steps.filter(pl.col("task") == "load_bronze")
    assert set(loaded["table_name"]) == {f"bronze_{t}" for t in tables}
    assert loaded["rows_out"].sum() == extract["rows_out"].sum()

    monkeypatch.setenv("DATAPLAT_EXECUTION_ID", "make-2")  # nothing new to load
    load_bronze.main(["--lake", url])
    again = ops.read_steps(lake, ops.step_keys(lake, execution_id="make-2"))
    assert set(again["status"]) == {"skipped"} and again.height == len(tables)

    executions = ops.summarize(steps)
    assert executions.height == 2 * len(tables)
    assert set(executions["status"]) == {"success"}
