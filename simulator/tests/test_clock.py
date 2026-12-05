from datetime import UTC, date, datetime

import pytest

from desim.clock import SimClock, day_bounds

START = date(2026, 1, 1)


def test_clock_starts_on_start_day():
    assert SimClock(START).today == START


def test_advance_moves_forward_and_returns_new_day():
    clock = SimClock(START)
    assert clock.advance() == date(2026, 1, 2)
    assert clock.advance(3) == date(2026, 1, 5)


def test_cannot_advance_past_end():
    clock = SimClock(START, end=date(2026, 1, 2))
    clock.advance()
    assert clock.finished
    with pytest.raises(ValueError):
        clock.advance()


def test_upcoming_yields_each_day_and_advances():
    clock = SimClock(START)
    assert list(clock.upcoming(3)) == [date(2026, 1, 2), date(2026, 1, 3), date(2026, 1, 4)]
    assert clock.today == date(2026, 1, 4)


def test_round_trip_to_dict_resumes_same_state():
    clock = SimClock(START, end=date(2026, 3, 31))
    clock.advance(10)
    restored = SimClock.from_dict(clock.to_dict())
    assert restored == clock


@pytest.mark.parametrize(
    "kwargs",
    [
        {"end": date(2025, 12, 31)},
        {"today": date(2025, 12, 31)},
        {"end": date(2026, 1, 5), "today": date(2026, 1, 6)},
    ],
)
def test_invalid_clocks_are_rejected(kwargs):
    with pytest.raises(ValueError):
        SimClock(START, **kwargs)


def test_advance_requires_positive_days():
    with pytest.raises(ValueError):
        SimClock(START).advance(0)


def test_day_bounds_cover_one_utc_day():
    start, end = day_bounds(date(2026, 1, 1))
    assert start == datetime(2026, 1, 1, tzinfo=UTC)
    assert end == datetime(2026, 1, 2, tzinfo=UTC)
