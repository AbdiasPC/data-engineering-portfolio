from datetime import date

import pytest

from desim import derive_seed

DAY = date(2026, 12, 4)


def test_same_inputs_give_same_seed():
    assert derive_seed(42, "retail", DAY) == derive_seed(42, "retail", DAY)


def test_known_value_is_stable_across_runs_and_machines():
    # Pinned so any change to the derivation breaks this test on purpose:
    # changing it would silently change every generated dataset.
    assert derive_seed(42, "retail", DAY) == 0x6C680629914525BE


@pytest.mark.parametrize(
    "other",
    [
        (43, "retail", DAY),
        (42, "payments", DAY),
        (42, "retail", date(2026, 12, 5)),
    ],
)
def test_any_input_change_gives_a_different_seed(other):
    assert derive_seed(*other) != derive_seed(42, "retail", DAY)


def test_seed_fits_in_64_bits():
    assert 0 <= derive_seed(42, "retail", DAY) < 2**64


@pytest.mark.parametrize(("base_seed", "scenario"), [(-1, "retail"), (42, ""), (42, "   ")])
def test_invalid_inputs_are_rejected(base_seed, scenario):
    with pytest.raises(ValueError):
        derive_seed(base_seed, scenario, DAY)
