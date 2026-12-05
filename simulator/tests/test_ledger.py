from datetime import UTC, date, datetime
from decimal import Decimal
from uuid import UUID

import pytest

from desim.ledger import FaultRecord, TruthLedger

DAY = date(2026, 1, 1)
ORDERS = [
    {"order_id": "o1", "amount": Decimal("10.50"), "at": datetime(2026, 1, 1, 9, tzinfo=UTC)},
    {"order_id": "o2", "amount": Decimal("3.00"), "at": datetime(2026, 1, 1, 10, tzinfo=UTC)},
]
FAULT = FaultRecord("duplicate", "orders", "o1", {"copies": 1})


@pytest.fixture
def ledger(tmp_path):
    return TruthLedger(tmp_path / "ledger")


def test_round_trip_truth_and_faults(ledger):
    ledger.write_day("retail", DAY, {"orders": ORDERS}, [FAULT])
    rows = ledger.truth("retail", DAY, "orders")
    assert [r["order_id"] for r in rows] == ["o1", "o2"]
    assert rows[0]["amount"] == "10.50"
    assert rows[0]["at"] == "2026-01-01T09:00:00+00:00"
    assert ledger.faults("retail", DAY) == [FAULT]


def test_rewriting_a_day_replaces_it_completely(ledger):
    ledger.write_day("retail", DAY, {"orders": ORDERS, "items": [{"id": 1}]}, [FAULT])
    ledger.write_day("retail", DAY, {"orders": ORDERS[:1]})
    assert len(ledger.truth("retail", DAY, "orders")) == 1
    assert ledger.entities("retail", DAY) == ["orders"]
    assert ledger.faults("retail", DAY) == []


def test_failed_write_keeps_the_previous_version(ledger):
    ledger.write_day("retail", DAY, {"orders": ORDERS})
    with pytest.raises(TypeError):
        ledger.write_day("retail", DAY, {"orders": [{"bad": object()}]})
    assert len(ledger.truth("retail", DAY, "orders")) == 2
    leftovers = [p.name for p in (ledger.root / "retail").iterdir() if p.name.startswith(".")]
    assert leftovers == []


def test_days_and_entities_are_listed_sorted(ledger):
    ledger.write_day("retail", date(2026, 1, 2), {"orders": []})
    ledger.write_day("retail", DAY, {"orders": [], "customers": []})
    assert ledger.days("retail") == [DAY, date(2026, 1, 2)]
    assert ledger.entities("retail", DAY) == ["customers", "orders"]


def test_missing_data_reads_as_empty(ledger):
    assert ledger.days("retail") == []
    assert ledger.entities("retail", DAY) == []
    assert ledger.truth("retail", DAY, "orders") == []
    assert ledger.faults("retail", DAY) == []


def test_uuids_are_stored_as_strings(ledger):
    uid = UUID("12345678-1234-4234-8234-123456789abc")
    ledger.write_day("retail", DAY, {"events": [{"event_id": uid}]})
    assert ledger.truth("retail", DAY, "events")[0]["event_id"] == str(uid)


@pytest.mark.parametrize("name", ["Retail", "../escape", "", "a b"])
def test_unsafe_names_are_rejected(ledger, name):
    with pytest.raises(ValueError):
        ledger.write_day(name, DAY, {"orders": []})
    with pytest.raises(ValueError):
        ledger.write_day("retail", DAY, {name: []})
