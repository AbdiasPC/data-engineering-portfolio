"""Fault injection: break delivery on purpose, and log every break.

The injector takes the *true* records of one entity for one day and returns
what a real, imperfect source would deliver, plus a ``FaultRecord`` for every
fault it applied. The true records are never modified.

Built-in faults, applied per record in this order:

``drop``
    The record is never delivered (lost event, skipped page, hard delete).
``null_field``
    One field from ``params["fields"]`` arrives empty (bad or missing value).
``duplicate``
    The record arrives 1 to ``params["max_copies"]`` extra times (client
    retries, re-sent files, overlapping extraction windows).
``delay``
    The record, with any duplicates, arrives 1 to ``params["max_days"]`` days
    late (late events, late files, restated data).
"""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

import numpy as np

from desim.ledger import FaultRecord

_ORDER = ("drop", "null_field", "duplicate", "delay")
_REQUIRED_PARAMS = {"drop": (), "null_field": ("fields",), "duplicate": (), "delay": ()}
_DEFAULTS = {"duplicate": {"max_copies": 1}, "delay": {"max_days": 1}}


@dataclass(frozen=True)
class FaultSpec:
    """How often one kind of fault happens, per record, and its settings."""

    name: str
    probability: float
    params: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.name not in _REQUIRED_PARAMS:
            raise ValueError(f"unknown fault {self.name!r}; expected one of {_ORDER}")
        if not 0.0 <= self.probability <= 1.0:
            raise ValueError("probability must be between 0 and 1")
        for required in _REQUIRED_PARAMS[self.name]:
            if not self.params.get(required):
                raise ValueError(f"fault {self.name!r} needs params[{required!r}]")
        for name in ("max_copies", "max_days"):
            if name in self.params and int(self.params[name]) < 1:
                raise ValueError(f"{name} must be at least 1")

    def param(self, name: str) -> Any:
        return self.params.get(name, _DEFAULTS.get(self.name, {}).get(name))


@dataclass
class Delivery:
    """What actually reaches the pipeline for one entity and day."""

    on_time: list[dict[str, Any]] = field(default_factory=list)
    delayed: dict[date, list[dict[str, Any]]] = field(default_factory=dict)

    @property
    def total(self) -> int:
        return len(self.on_time) + sum(len(rows) for rows in self.delayed.values())


class FaultInjector:
    """Applies a configured set of faults to the true records of an entity."""

    def __init__(self, specs: Sequence[FaultSpec] = ()) -> None:
        names = [s.name for s in specs]
        if len(names) != len(set(names)):
            raise ValueError("each fault may be configured only once")
        by_name = {s.name: s for s in specs}
        self.specs = [by_name[name] for name in _ORDER if name in by_name]

    def apply(
        self,
        entity: str,
        rows: Sequence[Mapping[str, Any]],
        key: str,
        day: date,
        rng: np.random.Generator,
    ) -> tuple[Delivery, list[FaultRecord]]:
        """Return the delivery for ``rows`` and the faults applied to them.

        ``key`` names the field that identifies a record in fault logs.
        """
        on_time: list[dict[str, Any]] = []
        delayed: dict[date, list[dict[str, Any]]] = defaultdict(list)
        log: list[FaultRecord] = []

        for row in rows:
            record_key = str(row[key])
            rolls = zip(self.specs, rng.random(len(self.specs)), strict=True)
            hit = {s.name: s for s, roll in rolls if roll < s.probability}

            if "drop" in hit:
                log.append(FaultRecord("drop", entity, record_key))
                continue

            delivered = dict(row)
            if spec := hit.get("null_field"):
                fields = list(spec.param("fields"))
                name = fields[int(rng.integers(len(fields)))]
                delivered[name] = None
                log.append(FaultRecord("null_field", entity, record_key, {"field": name}))

            copies = [delivered]
            if spec := hit.get("duplicate"):
                extra = int(rng.integers(1, spec.param("max_copies") + 1))
                copies += [dict(delivered) for _ in range(extra)]
                log.append(FaultRecord("duplicate", entity, record_key, {"copies": extra}))

            if spec := hit.get("delay"):
                days_late = int(rng.integers(1, spec.param("max_days") + 1))
                arrives = day + timedelta(days=days_late)
                delayed[arrives].extend(copies)
                log.append(
                    FaultRecord(
                        "delay",
                        entity,
                        record_key,
                        {"days_late": days_late, "arrives": arrives.isoformat()},
                    )
                )
            else:
                on_time.extend(copies)

        return Delivery(on_time, dict(delayed)), log
