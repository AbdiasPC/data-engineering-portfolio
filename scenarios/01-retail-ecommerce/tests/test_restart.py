from datetime import UTC, datetime

import boto3
import pytest
from moto import mock_aws

from dataplat.lake import LocalStore, open_store
from dataplat.state import open_state
from retail import restart

TABLES = ["orders", "customers"]


def fill(store):
    for key in ("raw/rds/orders/x.json", "bronze/rds/orders/x.parquet", "gold/agg/x.parquet"):
        store.put(key, b"x")
    store.put("ops/executions/run_date=2026-12-01/x.parquet", b"x")


def test_clear_lake_keeps_the_run_history_only(tmp_path):
    store = LocalStore(tmp_path / "lake")
    fill(store)
    assert restart.clear_lake(store) == 3
    assert store.list() == ["ops/executions/run_date=2026-12-01/x.parquet"]
    assert sorted(p.name for p in (tmp_path / "lake").iterdir()) == ["ops"]  # no empty folders


def test_clear_lake_on_s3_deletes_in_batches():
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="lake")
        store = open_store("s3://lake")
        fill(store)
        for i in range(1500):
            store.put(f"raw/clickstream/{i}.json.gz", b"x")
        assert restart.clear_lake(store) == 1503
        assert store.list() == ["ops/executions/run_date=2026-12-01/x.parquet"]


@pytest.mark.parametrize("kind", ["file", "dynamodb"])
def test_clear_state_forgets_watermarks_and_locks(kind, tmp_path, monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        url = f"file://{tmp_path / 'state'}" if kind == "file" else "dynamodb://etl_control"
        state = open_state(url, create=True)
        state.acquire("orders", "run-1")
        state.commit("orders", "run-1", datetime(2026, 12, 1, tzinfo=UTC), 5)
        state.acquire("customers", "run-2")  # left locked, as by a killed run
        restart.clear_state(url, TABLES)
        for table in TABLES:
            assert state.acquire(table, "run-3") is None  # unlocked, no watermark


def test_drop_catalog_tables():
    with mock_aws():
        glue = boto3.client("glue", region_name="us-east-1")
        glue.create_database(DatabaseInput={"Name": "retail_lake"})
        for name in ("raw_orders", "gold_x"):
            glue.create_table(DatabaseName="retail_lake", TableInput={"Name": name})
        assert sorted(restart.drop_catalog_tables("retail_lake", glue)) == ["gold_x", "raw_orders"]
        assert glue.get_tables(DatabaseName="retail_lake")["TableList"] == []


def test_main_resets_everything_then_runs_the_backfill(tmp_path, monkeypatch, capsys):
    data = tmp_path / "data"
    (data / "olist").mkdir(parents=True)
    (data / "olist" / "olist_orders_dataset.csv").write_text("order_id\n")
    for name in restart.LOCAL_DIRS:
        (data / name).mkdir(parents=True)
        (data / name / "f").write_text("x")
    fill(LocalStore(data / "lake"))
    calls = []
    monkeypatch.setattr(
        restart.backfill, "run", lambda *args, **kw: calls.append((args, kw)) or {"orders": 7}
    )
    restart.main([
        "--data-dir", str(data), "--lake", f"file://{data / 'lake'}",
        "--state", f"file://{data / 'state'}", "--database-url", "postgresql://db/retail",
        "--today", "2026-12-11",
    ])  # fmt: skip

    assert LocalStore(data / "lake").list() == ["ops/executions/run_date=2026-12-01/x.parquet"]
    assert not any((data / name).exists() for name in restart.LOCAL_DIRS)
    ((args, kw),) = calls
    assert args[1:] == ("postgresql://db/retail", datetime(2026, 12, 11).date(), 90, 2026)
    assert kw == {"reset": True}
    assert "7 orders" in capsys.readouterr().out


def test_main_deletes_nothing_without_the_olist_files(tmp_path, monkeypatch):
    data = tmp_path / "data"
    fill(LocalStore(data / "lake"))
    monkeypatch.setenv("RETAIL_DATABASE_URL", "postgresql://db/retail")
    with pytest.raises(SystemExit, match="no Olist files"):
        restart.main(["--data-dir", str(data), "--lake", f"file://{data / 'lake'}"])
    assert len(LocalStore(data / "lake").list()) == 4


def test_store_url_from_the_rds_secret(monkeypatch):
    for name in ("RETAIL_DATABASE_URL",):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("RETAIL_DATABASE_SECRET_ARN", "arn:secret")
    monkeypatch.setenv("RETAIL_DATABASE_HOST", "db.example")
    seen = []
    monkeypatch.setattr(
        restart.awscreds, "database_url", lambda *a: seen.append(a) or "postgresql://from-secret"
    )
    assert restart.store_url(None) == "postgresql://from-secret"
    assert seen == [("arn:secret", "db.example", "retail")]
