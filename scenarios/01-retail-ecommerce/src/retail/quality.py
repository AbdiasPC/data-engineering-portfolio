"""Data quality checks after the build: is gold fresh, and does it match the truth?

dbt's tests check that the warehouse is internally consistent. These two
kinds check it against the outside world, for the simulated day the replay
just applied (the latest day in the truth ledger):

* **freshness**: each gold table's latest date has reached that day, so a
  table that silently stopped moving fails the run;
* **reconciliation**: the day's orders, GMV and payments in gold equal what
  the simulator recorded as really happening, to the cent. Faults in the
  pipeline (a lost extract, a duplicated row) show up here, not only in tests.

Every check is written to the data quality table (``retail_test_results`` in
``data_ops``, see ``retail.ops``), passing or not. A failed error-severity check
exits 1, so the run fails before publishing and the alert goes out. Without a
ledger (a ``make`` run on a store loaded some other way) the checks are recorded
as skipped.

Run it after ``dbt build``::

    python -m retail.quality --warehouse data/warehouse/retail.duckdb \\
        --ledger-dir data/ledger --lake file://data/lake
"""

import argparse
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb

from retail import ops
from retail.lake import open_store

SCENARIO = "retail"  # the store's scenario in the truth ledger


@dataclass(frozen=True)
class Freshness:
    schema: str
    table: str
    day: str  # SQL for the row's date
    severity: str = "error"


# Order tables move with every replayed day. Sessions too, but web events can
# arrive a day late by design, so a quiet funnel only warns.
FRESHNESS = (
    Freshness("gold", "fact_order_items", "cast(purchased_at as date)"),
    Freshness("gold", "fact_order_fulfillment", "cast(purchased_at as date)"),
    Freshness("gold", "bi_orders", "purchase_date"),
    Freshness("gold", "bi_sales_daily", "full_date"),
    Freshness("gold", "agg_daily_sales", "full_date"),
    Freshness("gold", "fact_sessions", "cast(started_at as date)", "warn"),
    Freshness("gold", "bi_funnel_daily", "full_date", "warn"),
)


def _now() -> datetime:
    return ops._now()


def latest_day(ledger_dir: Path) -> date | None:
    """The last simulated day the replay applied, from the truth ledger."""
    folder = ledger_dir / SCENARIO
    days = sorted(p.name.removeprefix("day=") for p in folder.glob("day=*") if p.is_dir())
    return date.fromisoformat(days[-1]) if days else None


def freshness(con: duckdb.DuckDBPyConnection, day: date) -> list[ops.Check]:
    checks = []
    for item in FRESHNESS:
        target = (item.schema, item.schema, item.table)
        started = _now()
        check = ops.Check("freshness", f"freshness_{item.table}", target, "pass",
                          severity=item.severity, expected=f">= {day}", checked_day=day,
                          started_at=started)  # fmt: skip
        try:
            latest = con.execute(f"SELECT max({item.day}) FROM {item.schema}.{item.table}")
            observed = latest.fetchone()[0]
        except duckdb.Error as error:
            check.status, check.message = "error", f"{type(error).__name__}: {error}"
        else:
            check.observed = str(observed)
            if observed is None or observed < day:
                behind = "no rows" if observed is None else f"{(day - observed).days} day(s) behind"
                check.status = "fail" if item.severity == "error" else "warn"
                check.message = f"{item.table} is {behind} the replay ({day})"
        check.ended_at = _now()
        checks.append(check)
    return checks


def _truth(ledger_dir: Path, day: date) -> dict[str, object]:
    """The day's new orders, their item value and payments, as the simulator recorded them."""
    from desim.ledger import TruthLedger

    ledger = TruthLedger(ledger_dir)
    new = {o["order_id"] for o in ledger.truth(SCENARIO, day, "orders")
           if o["purchased_at"][:10] == day.isoformat()}  # fmt: skip
    gmv = sum((Decimal(i["price"]) for i in ledger.truth(SCENARIO, day, "order_items")
               if i["order_id"] in new), Decimal(0))  # fmt: skip
    paid = sum((Decimal(p["amount"]) for p in ledger.truth(SCENARIO, day, "payments")
                if p["order_id"] in new), Decimal(0))  # fmt: skip
    return {"orders": len(new), "gmv": gmv, "payments": paid}


def reconciliation(con: duckdb.DuckDBPyConnection, ledger_dir: Path, day: date) -> list[ops.Check]:
    """Gold's numbers for the day against the ledger's: orders, GMV, payments."""
    started = _now()
    truth = _truth(ledger_dir, day)
    target = ("gold", "gold", "bi_orders")
    try:
        orders, gmv, paid = con.execute(
            "SELECT count(*), coalesce(sum(order_gmv), 0), coalesce(sum(amount_paid), 0) "
            "FROM gold.bi_orders WHERE purchase_date = ?",
            [day],
        ).fetchone()
    except duckdb.Error as error:
        return [ops.Check("reconciliation", "reconcile_orders", target, "error", checked_day=day,
                          started_at=started, ended_at=_now(),
                          message=f"{type(error).__name__}: {error}")]  # fmt: skip
    gold = {"orders": orders, "gmv": Decimal(str(gmv)), "payments": Decimal(str(paid))}
    checks = []
    for measure, column in (("orders", None), ("gmv", "order_gmv"), ("payments", "amount_paid")):
        want, got = truth[measure], gold[measure]
        if measure != "orders":
            want, got = round(want, 2), round(got, 2)
        check = ops.Check(
            "reconciliation", f"reconcile_{measure}", target, "pass" if want == got else "fail",
            column=column, expected=str(want), observed=str(got), checked_day=day,
            started_at=started, ended_at=_now(),
        )  # fmt: skip
        if want != got:
            check.message = f"{measure} on {day}: gold has {got}, the ledger {want}"
            if measure == "orders":
                check.failures = abs(int(got) - int(want))
        checks.append(check)
    return checks


def run(warehouse: Path, ledger_dir: Path) -> list[ops.Check]:
    day = latest_day(ledger_dir)
    if day is None:
        why = f"no replayed day in {ledger_dir}: nothing to check against"
        return [ops.Check(kind, kind, ops.WILDCARD, "skipped", message=why)
                for kind in ("freshness", "reconciliation")]  # fmt: skip
    with duckdb.connect(str(warehouse), read_only=True) as con:
        return freshness(con, day) + reconciliation(con, ledger_dir, day)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse/retail.duckdb"))
    parser.add_argument("--ledger-dir", type=Path, default=Path("data/ledger"))
    parser.add_argument("--lake", default="file://data/lake")
    args = parser.parse_args(argv)

    checks = run(args.warehouse, args.ledger_dir)
    try:
        ops.write_checks(open_store(args.lake), "quality", checks)
    except Exception as error:  # monitoring must never break the data
        print(f"warning: could not record the checks: {error}")
    for check in checks:
        detail = f"  {check.message}" if check.message else ""
        print(f"{check.status:>7}  {check.kind:<14} {check.name}{detail}")
    failed = [c for c in checks if c.failed]
    if failed:
        print(f"{len(failed)} check(s) failed: gold isn't published")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
