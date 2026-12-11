from datetime import date

import duckdb
import polars as pl
import pytest

from desim.ledger import TruthLedger
from retail import ops, quality
from retail.lake import LocalStore

DAY = date(2026, 9, 11)


@pytest.fixture
def ledger(tmp_path):
    root = tmp_path / "ledger"
    TruthLedger(root).write_day("retail", date(2026, 9, 10), {"orders": []})
    TruthLedger(root).write_day("retail", DAY, {
        "orders": [
            {"order_id": "a", "purchased_at": "2026-09-11T10:00:00"},
            {"order_id": "b", "purchased_at": "2026-09-11T23:59:59"},
            # changed today, placed yesterday: not one of today's orders
            {"order_id": "old", "purchased_at": "2026-09-10T23:51:24"},
        ],
        "order_items": [
            {"order_id": "a", "price": "10.10"}, {"order_id": "a", "price": "5.00"},
            {"order_id": "b", "price": "20.00"},
        ],
        "payments": [{"order_id": "a", "amount": "18.10"}, {"order_id": "b", "amount": "24.00"}],
    })  # fmt: skip
    return root


def warehouse(path, orders, latest=DAY, sessions=DAY):
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA gold")
    con.execute(
        "CREATE TABLE gold.bi_orders (order_id VARCHAR, purchase_date DATE, "
        "order_gmv DECIMAL(12,2), amount_paid DECIMAL(12,2))"
    )
    con.executemany("INSERT INTO gold.bi_orders VALUES (?, ?, ?, ?)", orders)
    for item in quality.FRESHNESS:
        if item.table == "bi_orders":
            continue
        if item.day.startswith("cast("):  # cast(<timestamp column> as date)
            column, kind = item.day.removeprefix("cast(").split()[0], "TIMESTAMP"
        else:
            column, kind = item.day, "DATE"
        con.execute(f"CREATE TABLE gold.{item.table} ({column} {kind})")
        when = sessions if item.severity == "warn" else latest
        con.execute(f"INSERT INTO gold.{item.table} VALUES (?)", [when])
    con.close()
    return path


GOOD = [("a", DAY, 15.10, 18.10), ("b", DAY, 20.00, 24.00), ("y", date(2026, 9, 10), 1, 1)]


def test_a_matching_day_passes_every_check(tmp_path, ledger):
    checks = quality.run(warehouse(tmp_path / "w.duckdb", GOOD), ledger)
    assert {c.kind for c in checks} == {"freshness", "reconciliation"}
    assert all(c.status == "pass" for c in checks), [(c.name, c.message) for c in checks]
    assert all(c.checked_day == DAY for c in checks)
    by_name = {c.name: c for c in checks}
    assert by_name["reconcile_orders"].observed == "2"
    assert by_name["reconcile_gmv"].expected == by_name["reconcile_gmv"].observed == "35.10"
    assert by_name["reconcile_payments"].observed == "42.10"


def test_a_lost_order_fails_reconciliation(tmp_path, ledger):
    checks = quality.run(warehouse(tmp_path / "w.duckdb", GOOD[:1] + GOOD[2:]), ledger)
    failed = {c.name: c for c in checks if c.failed}
    assert set(failed) == {"reconcile_orders", "reconcile_gmv", "reconcile_payments"}
    assert failed["reconcile_orders"].failures == 1
    assert "gold has 15.10, the ledger 35.10" in failed["reconcile_gmv"].message


def test_a_table_that_stopped_moving_fails_freshness(tmp_path, ledger):
    stale = warehouse(tmp_path / "w.duckdb", GOOD, latest=date(2026, 9, 9))
    failed = [c for c in quality.run(stale, ledger) if c.failed]
    assert failed and all(c.kind == "freshness" for c in failed)
    assert "2 day(s) behind the replay (2026-09-11)" in failed[0].message


def test_a_quiet_funnel_only_warns(tmp_path, ledger):
    quiet = warehouse(tmp_path / "w.duckdb", GOOD, sessions=date(2026, 9, 10))
    checks = quality.run(quiet, ledger)
    warned = {c.target[2] for c in checks if c.status == "warn"}
    assert warned == {"fact_sessions", "bi_funnel_daily"}
    assert not any(c.failed for c in checks)


def test_without_a_ledger_the_checks_are_skipped(tmp_path):
    checks = quality.run(tmp_path / "missing.duckdb", tmp_path / "no-ledger")
    assert [c.status for c in checks] == ["skipped", "skipped"]


def test_checks_are_recorded_and_a_failure_fails_the_task(tmp_path, ledger, capsys):
    path = warehouse(tmp_path / "w.duckdb", GOOD[:1])
    lake = f"file://{tmp_path / 'lake'}"
    with pytest.raises(SystemExit) as exit_:
        quality.main(["--warehouse", str(path), "--ledger-dir", str(ledger), "--lake", lake])
    assert exit_.value.code == 1
    assert "check(s) failed: gold isn't published" in capsys.readouterr().out
    (key,) = LocalStore(tmp_path / "lake").list(ops.CHECKS)
    recorded = pl.read_parquet(tmp_path / "lake" / key)
    assert recorded.schema == pl.Schema(ops.CHECK_SCHEMA)
    assert set(recorded["kind"]) == {"freshness", "reconciliation"}
