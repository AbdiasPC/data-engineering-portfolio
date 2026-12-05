"""Simulated time.

Nothing in the simulator reads the real clock. A ``SimClock`` holds the
current simulated day and moves forward only when told to, so a run can be
paused, resumed, replayed or fast-forwarded and always gives the same result.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta


@dataclass
class SimClock:
    """The current simulated day, between ``start`` and an optional ``end``."""

    start: date
    end: date | None = None
    today: date | None = None

    def __post_init__(self) -> None:
        if self.end is not None and self.end < self.start:
            raise ValueError("end must not be before start")
        if self.today is None:
            self.today = self.start
        if self.today < self.start or (self.end is not None and self.today > self.end):
            raise ValueError("today must be between start and end")

    @property
    def finished(self) -> bool:
        """True once the clock has reached its last day."""
        return self.end is not None and self.today == self.end

    def advance(self, days: int = 1) -> date:
        """Move forward ``days`` days and return the new simulated day."""
        if days < 1:
            raise ValueError("days must be at least 1")
        new_day = self.today + timedelta(days=days)
        if self.end is not None and new_day > self.end:
            raise ValueError(f"cannot advance past end ({self.end.isoformat()})")
        self.today = new_day
        return new_day

    def upcoming(self, days: int) -> Iterator[date]:
        """Yield the next ``days`` simulated days, advancing the clock for each."""
        for _ in range(days):
            yield self.advance()

    def to_dict(self) -> dict[str, str | None]:
        """Serialize the clock so a run can resume where it stopped."""
        return {
            "start": self.start.isoformat(),
            "end": self.end.isoformat() if self.end else None,
            "today": self.today.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, str | None]) -> "SimClock":
        end = data.get("end")
        return cls(
            start=date.fromisoformat(data["start"]),
            end=date.fromisoformat(end) if end else None,
            today=date.fromisoformat(data["today"]),
        )


def day_bounds(day: date) -> tuple[datetime, datetime]:
    """Return the UTC start (inclusive) and end (exclusive) of a simulated day."""
    start = datetime.combine(day, time.min, tzinfo=UTC)
    return start, start + timedelta(days=1)
