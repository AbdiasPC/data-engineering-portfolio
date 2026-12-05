"""The truth ledger: what really happened, recorded before any faults.

Pipelines are tested against the ledger, not against their own output. For
each scenario and simulated day it keeps:

* the **truth**: every record the source really produced, per entity;
* the **faults**: every problem the fault injector applied on delivery.

Layout on disk (JSON Lines, one folder per scenario and day)::

    <root>/<scenario>/day=2026-01-01/truth/<entity>.jsonl
    <root>/<scenario>/day=2026-01-01/faults.jsonl

A day is written as a whole and replaces any earlier version atomically, so
regenerating a day is idempotent and a crash never leaves half a day behind.
Values are stored as JSON: dates, datetimes, decimals and UUIDs come back as
strings.
"""

import json
import os
import re
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
_DAY_PREFIX = "day="


@dataclass(frozen=True)
class FaultRecord:
    """One fault applied to one record during delivery."""

    fault: str
    entity: str
    key: str
    detail: dict[str, Any] = field(default_factory=dict)


def _check_name(kind: str, value: str) -> None:
    if not _NAME.match(value):
        raise ValueError(f"{kind} {value!r} must be lowercase letters, digits, '_' or '-'")


def _to_json(value: Any) -> Any:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal | UUID):
        return str(value)
    raise TypeError(f"cannot store {type(value).__name__} in the ledger")


def _write_jsonl(path: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, default=_to_json, sort_keys=True))
            fh.write("\n")


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


class TruthLedger:
    """File-backed ledger of truth and faults per scenario and simulated day."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def _day_dir(self, scenario: str, day: date) -> Path:
        _check_name("scenario", scenario)
        return self.root / scenario / f"{_DAY_PREFIX}{day.isoformat()}"

    def write_day(
        self,
        scenario: str,
        day: date,
        truth: Mapping[str, Sequence[Mapping[str, Any]]],
        faults: Sequence[FaultRecord] = (),
    ) -> None:
        """Record one simulated day, replacing any earlier version of it."""
        target = self._day_dir(scenario, day)
        for entity in truth:
            _check_name("entity", entity)
        target.parent.mkdir(parents=True, exist_ok=True)

        staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=target.parent))
        try:
            (staging / "truth").mkdir()
            for entity, rows in truth.items():
                _write_jsonl(staging / "truth" / f"{entity}.jsonl", rows)
            _write_jsonl(staging / "faults.jsonl", [asdict(f) for f in faults])

            if target.exists():
                retired = target.with_name(f".retired-{target.name}")
                shutil.rmtree(retired, ignore_errors=True)
                os.replace(target, retired)
                os.replace(staging, target)
                shutil.rmtree(retired, ignore_errors=True)
            else:
                os.replace(staging, target)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise

    def truth(self, scenario: str, day: date, entity: str) -> list[dict[str, Any]]:
        """Return the true records of one entity on one day (empty if none)."""
        _check_name("entity", entity)
        return _read_jsonl(self._day_dir(scenario, day) / "truth" / f"{entity}.jsonl")

    def entities(self, scenario: str, day: date) -> list[str]:
        """Return the entities recorded for a day, sorted."""
        folder = self._day_dir(scenario, day) / "truth"
        return sorted(p.stem for p in folder.glob("*.jsonl")) if folder.exists() else []

    def faults(self, scenario: str, day: date) -> list[FaultRecord]:
        """Return the faults applied on a day, in the order they were applied."""
        rows = _read_jsonl(self._day_dir(scenario, day) / "faults.jsonl")
        return [FaultRecord(**row) for row in rows]

    def days(self, scenario: str) -> list[date]:
        """Return every recorded day of a scenario, sorted."""
        _check_name("scenario", scenario)
        folder = self.root / scenario
        if not folder.exists():
            return []
        return sorted(
            date.fromisoformat(p.name.removeprefix(_DAY_PREFIX))
            for p in folder.iterdir()
            if p.is_dir() and p.name.startswith(_DAY_PREFIX)
        )
