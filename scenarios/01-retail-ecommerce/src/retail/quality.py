"""Data quality checks after the build: is gold fresh, and does it match the truth?

dbt's tests check that the warehouse is internally consistent. These two
kinds check it against the outside world, the truth ledger the simulator
writes as it replays:

* **freshness**: each gold table's latest date has reached the last day the
  ledger has something for it (a new order, an order with items, a web
  session), so a table that silently stopped moving fails the run. Not the
  last replayed day: a day can be quiet, and an empty day isn't a late table;
* **reconciliation**: for the day the replay just applied (the latest day in
  the ledger), orders, GMV and payments in gold equal what the simulator
  recorded as really happening, to the cent. Faults in the pipeline (a lost
  extract, a duplicated row) show up here, not only in tests.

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

from dataplat import ops
from dataplat.lake import open_store

SCENARIO = "retail"  # the store's scenario in the truth ledger
CLICKSTREAM = "retail-clickstream"  # the website's


@dataclass(frozen=True)
class Freshness:
    schema: str
    table: str
    day: str  # SQL for the row's date
    source: str  # what in the ledger moves it: orders, items or sessions
    severity: str = "error"


# Order tables move with every day that has a new order (sales tables, with
# one that has items). Sessions too, but web events can arrive a day late by
# design, so a quiet funnel only warns.
FRESHNESS = (
    Freshness("gold", "fact_order_items", "cast(purchased_at as date)", "items"),
    Freshness("gold", "fact_order_fulfillment", "cast(purchased_at as date)", "orders"),
    Freshness("gold", "bi_orders", "purchase_date", "orders"),
    Freshness("gold", "bi_sales_daily", "full_date", "items"),
    Freshness("gold", "agg_daily_sales", "full_date", "items"),
    Freshness("gold", "fact_sessions", "cast(started_at as date)", "sessions", "warn"),
    Freshness("gold", "bi_funnel_daily", "full_date", "sessions", "warn"),
)
SOURCES = {"orders": "new order", "items": "sale", "sessions": "web session"}


def _now() -> datetime:
    return ops._now()


def latest_day(ledger_dir: Path) -> date | None:
    """The last simulated day the replay applied, from the truth ledger."""
    folder = ledger_dir / SCENARIO
    days = sorted(p.name.removeprefix("day=") for p in folder.glob("day=*") if p.is_dir())
    return date.fromisoformat(days[-1]) if days else None


def _new_orders(ledger, day: date) -> set[str]:
    return {o["order_id"] for o in ledger.truth(SCENARIO, day, "orders")
            if o["purchased_at"][:10] == day.isoformat()}  # fmt: skip


def expected_days(ledger_dir: Path) -> dict[str, date | None]:
    """The last day the ledger has a new order, a sale and a web session on.

    Walks back from the latest day, so it reads a few days, not the history.
    """
    from desim.ledger import TruthLedger

    ledger = TruthLedger(ledger_dir)

    def last(scenario: str, has) -> date | None:
        return next((d for d in reversed(ledger.days(scenario)) if has(d)), None)

    def sold(day: date) -> bool:
        new = _new_orders(ledger, day)
        return any(i["order_id"] in new for i in ledger.truth(SCENARIO, day, "order_items"))

    def browsed(day: date) -> bool:
        return any(s["started_at"][:10] == day.isoformat()
                   for s in ledger.truth(CLICKSTREAM, day, "sessions"))  # fmt: skip

    return {
        "orders": last(SCENARIO, lambda d: bool(_new_orders(ledger, d))),
        "items": last(SCENARIO, sold),
        "sessions": last(CLICKSTREAM, browsed),
    }


def freshness(con: duckdb.DuckDBPyConnection, expected: dict[str, date | None]) -> list[ops.Check]:
    """Each gold table against the last day the ledger has something for it."""
    checks = []
    for item in FRESHNESS:
        target = (item.schema, item.schema, item.table)
        day, what = expected.get(item.source), SOURCES[item.source]
        started = _now()
        check = ops.Check("freshness", f"freshness_{item.table}", target, "pass",
                          severity=item.severity, checked_day=day, started_at=started,
                          expected=f">= {day}" if day else None)  # fmt: skip
        if day is None:
            check.status, check.message = "skipped", f"no {what} in the ledger yet"
            check.ended_at = _now()
            checks.append(check)
            continue
        try:
            latest = con.execute(f"SELECT max({item.day}) FROM {item.schema}.{item.table}")
            observed = latest.fetchone()[0]
        except duckdb.Error as error:
            check.status, check.message = "error", f"{type(error).__name__}: {error}"
        else:
            check.observed = str(observed)
            if observed is None or observed < day:
                behind = (
                    "has no rows"
                    if observed is None
                    else f"is {(day - observed).days} day(s) behind"
                )
                check.status = "fail" if item.severity == "error" else "warn"
                check.message = f"{item.table} {behind} the ledger's last {what} ({day})"
        check.ended_at = _now()
        checks.append(check)
    return checks


def _truth(ledger_dir: Path, day: date) -> dict[str, object]:
    """The day's new orders, their item value and payments, as the simulator recorded them."""
    from desim.ledger import TruthLedger

    ledger = TruthLedger(ledger_dir)
    new = _new_orders(ledger, day)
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
        return freshness(con, expected_days(ledger_dir)) + reconciliation(con, ledger_dir, day)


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
