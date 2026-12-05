from collections import Counter
from datetime import date, timedelta

import numpy as np
import pytest

from desim.faults import FaultInjector, FaultSpec

DAY = date(2026, 1, 1)
ROWS = [{"id": f"r{i}", "amount": i, "city": "Recife"} for i in range(200)]


def rng(seed=1):
    return np.random.default_rng(seed)


def keys(rows):
    return Counter(r["id"] for r in rows)


def test_no_faults_delivers_everything_unchanged():
    delivery, log = FaultInjector().apply("orders", ROWS, "id", DAY, rng())
    assert delivery.on_time == ROWS
    assert delivery.delayed == {}
    assert log == []


def test_certain_drop_delivers_nothing_and_logs_every_record():
    delivery, log = FaultInjector([FaultSpec("drop", 1.0)]).apply("orders", ROWS, "id", DAY, rng())
    assert delivery.total == 0
    assert {f.key for f in log} == {r["id"] for r in ROWS}


def test_duplicates_add_logged_copies():
    spec = FaultSpec("duplicate", 1.0, {"max_copies": 3})
    delivery, log = FaultInjector([spec]).apply("orders", ROWS, "id", DAY, rng())
    copies = {f.key: f.detail["copies"] for f in log}
    assert keys(delivery.on_time) == Counter({k: 1 + n for k, n in copies.items()})
    assert all(1 <= n <= 3 for n in copies.values())


def test_delay_moves_records_and_their_duplicates_to_a_later_day():
    specs = [FaultSpec("delay", 1.0, {"max_days": 2}), FaultSpec("duplicate", 1.0)]
    delivery, log = FaultInjector(specs).apply("orders", ROWS, "id", DAY, rng())
    assert delivery.on_time == []
    assert set(delivery.delayed) <= {DAY + timedelta(days=1), DAY + timedelta(days=2)}
    arrivals = {f.key: f.detail["arrives"] for f in log if f.fault == "delay"}
    for arrives, rows in delivery.delayed.items():
        for row in rows:
            assert arrivals[row["id"]] == arrives.isoformat()
    assert delivery.total == 2 * len(ROWS)


def test_null_field_empties_one_field_and_leaves_truth_intact():
    spec = FaultSpec("null_field", 1.0, {"fields": ["amount", "city"]})
    delivery, log = FaultInjector([spec]).apply("orders", ROWS, "id", DAY, rng())
    for row, fault in zip(delivery.on_time, log, strict=True):
        assert row[fault.detail["field"]] is None
    assert all(r["city"] == "Recife" for r in ROWS)


def test_same_generator_state_gives_same_faults():
    specs = [FaultSpec("drop", 0.1), FaultSpec("duplicate", 0.2), FaultSpec("delay", 0.1)]
    first = FaultInjector(specs).apply("orders", ROWS, "id", DAY, rng(5))
    second = FaultInjector(specs).apply("orders", ROWS, "id", DAY, rng(5))
    assert first == second


def test_every_difference_from_truth_is_explained_by_the_log():
    specs = [
        FaultSpec("drop", 0.1),
        FaultSpec("null_field", 0.1, {"fields": ["city"]}),
        FaultSpec("duplicate", 0.15, {"max_copies": 2}),
        FaultSpec("delay", 0.1, {"max_days": 3}),
    ]
    delivery, log = FaultInjector(specs).apply("orders", ROWS, "id", DAY, rng(9))

    expected = Counter({r["id"]: 1 for r in ROWS})
    for fault in log:
        if fault.fault == "drop":
            del expected[fault.key]
        elif fault.fault == "duplicate":
            expected[fault.key] += fault.detail["copies"]

    delivered = keys(delivery.on_time)
    for rows in delivery.delayed.values():
        delivered += keys(rows)
    assert delivered == expected
    assert {f.fault for f in log} == {"drop", "null_field", "duplicate", "delay"}


@pytest.mark.parametrize(
    ("name", "probability", "params"),
    [
        ("teleport", 0.1, {}),
        ("drop", 1.5, {}),
        ("null_field", 0.1, {}),
        ("delay", 0.1, {"max_days": 0}),
    ],
)
def test_invalid_specs_are_rejected(name, probability, params):
    with pytest.raises(ValueError):
        FaultSpec(name, probability, params)


def test_a_fault_can_be_configured_only_once():
    with pytest.raises(ValueError):
        FaultInjector([FaultSpec("drop", 0.1), FaultSpec("drop", 0.2)])
