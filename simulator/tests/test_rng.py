from datetime import date

import pytest

from desim.rng import deterministic_uuid, rng_for

DAY = date(2026, 1, 1)


def test_same_inputs_give_same_draws():
    a = rng_for(7, "retail", DAY).integers(0, 1_000_000, size=5)
    b = rng_for(7, "retail", DAY).integers(0, 1_000_000, size=5)
    assert a.tolist() == b.tolist()


def test_streams_are_independent():
    orders = rng_for(7, "retail", DAY, stream="orders").integers(0, 1_000_000, size=5)
    clicks = rng_for(7, "retail", DAY, stream="clickstream").integers(0, 1_000_000, size=5)
    assert orders.tolist() != clicks.tolist()


def test_extra_draws_in_one_stream_do_not_change_another():
    before = rng_for(7, "retail", DAY, stream="orders").random(3).tolist()
    clicks = rng_for(7, "retail", DAY, stream="clickstream")
    clicks.random(1_000)
    after = rng_for(7, "retail", DAY, stream="orders").random(3).tolist()
    assert before == after


def test_blank_stream_is_rejected():
    with pytest.raises(ValueError):
        rng_for(7, "retail", DAY, stream=" ")


def test_deterministic_uuid_repeats_for_same_generator_state():
    first = [deterministic_uuid(rng_for(7, "retail", DAY)) for _ in range(2)]
    assert first[0] == first[1]
    assert first[0].version == 4


def test_deterministic_uuids_differ_within_a_run():
    rng = rng_for(7, "retail", DAY)
    ids = {deterministic_uuid(rng) for _ in range(1_000)}
    assert len(ids) == 1_000
