"""End-to-end tests with a small example scenario: a toy shop's orders."""

from collections import Counter
from collections.abc import Mapping
from datetime import date, timedelta

import numpy as np
import pytest

from desim.faults import FaultInjector, FaultSpec
from desim.ledger import TruthLedger
from desim.rng import deterministic_uuid
from desim.scenario import MemorySink, simulate_day

START = date(2026, 1, 1)
SEED = 2026


class ToyShop:
    """About 50 orders a day with skewed amounts, plus a few reviews."""

    name = "toy-shop"
    keys: Mapping[str, str] = {"orders": "order_id", "reviews": "review_id"}

    def generate(self, day: date, rng: np.random.Generator) -> dict[str, list[dict]]:
        orders = [
            {
                "order_id": str(deterministic_uuid(rng)),
                "day": day,
                "amount": round(float(rng.lognormal(mean=3.5, sigma=0.6)), 2),
            }
            for _ in range(int(rng.poisson(50)))
        ]
        reviews = [
            {"review_id": f"rev-{o['order_id']}", "score": int(rng.integers(1, 6))}
            for o in orders
            if rng.random() < 0.2
        ]
        return {"orders": orders, "reviews": reviews}


FAULTS = {
    "orders": FaultInjector(
        [
            FaultSpec("drop", 0.02),
            FaultSpec("duplicate", 0.05, {"max_copies": 2}),
            FaultSpec("delay", 0.05, {"max_days": 2}),
        ]
    )
}


def run(tmp_path, days=5, faults=FAULTS):
    ledger, sink = TruthLedger(tmp_path / "ledger"), MemorySink()
    results = [
        simulate_day(
            ToyShop(),
            START + timedelta(days=i),
            base_seed=SEED,
            ledger=ledger,
            sink=sink,
            faults=faults,
        )
        for i in range(days)
    ]
    return ledger, sink, results


def test_same_seed_reproduces_truth_faults_and_delivery(tmp_path):
    ledger_a, sink_a, results_a = run(tmp_path / "a")
    ledger_b, sink_b, results_b = run(tmp_path / "b")
    assert results_a == results_b
    assert sink_a.received == sink_b.received
    for day in ledger_a.days("toy-shop"):
        assert ledger_a.truth("toy-shop", day, "orders") == ledger_b.truth(
            "toy-shop", day, "orders"
        )


def test_ledger_explains_every_delivered_order(tmp_path):
    ledger, sink, _ = run(tmp_path, days=5)

    expected = Counter()
    for day in ledger.days("toy-shop"):
        expected.update(o["order_id"] for o in ledger.truth("toy-shop", day, "orders"))
        for fault in ledger.faults("toy-shop", day):
            if fault.entity != "orders":
                continue
            if fault.fault == "drop":
                del expected[fault.key]
            elif fault.fault == "duplicate":
                expected[fault.key] += fault.detail["copies"]

    delivered = Counter(
        row["order_id"]
        for (entity, _), rows in sink.received.items()
        if entity == "orders"
        for row in rows
    )
    assert delivered == expected


def test_late_orders_arrive_on_the_logged_day(tmp_path):
    ledger, sink, _ = run(tmp_path, days=5)
    for day in ledger.days("toy-shop"):
        for fault in ledger.faults("toy-shop", day):
            if fault.fault == "delay":
                arrives = date.fromisoformat(fault.detail["arrives"])
                ids = {r["order_id"] for r in sink.received[("orders", arrives)]}
                assert fault.key in ids


def test_entities_without_faults_are_delivered_exactly(tmp_path):
    ledger, sink, _ = run(tmp_path, days=3)
    for day in ledger.days("toy-shop"):
        truth = ledger.truth("toy-shop", day, "reviews")
        delivered = sink.received.get(("reviews", day), [])
        assert [r["review_id"] for r in delivered] == [r["review_id"] for r in truth]


def test_rerunning_a_day_leaves_the_ledger_unchanged(tmp_path):
    ledger, _, _ = run(tmp_path, days=1)
    before = ledger.truth("toy-shop", START, "orders"), ledger.faults("toy-shop", START)
    simulate_day(ToyShop(), START, base_seed=SEED, ledger=ledger, sink=MemorySink(), faults=FAULTS)
    assert (ledger.truth("toy-shop", START, "orders"), ledger.faults("toy-shop", START)) == before


def test_faults_for_unknown_entities_are_rejected(tmp_path):
    with pytest.raises(ValueError):
        run(tmp_path, days=1, faults={"payments": FaultInjector()})
