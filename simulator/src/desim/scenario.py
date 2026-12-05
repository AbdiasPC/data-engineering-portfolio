"""Running one simulated day of a scenario, end to end.

A scenario only has to say what really happened on a day (``generate``) and
which field identifies each entity's records (``keys``). ``simulate_day`` does
the rest, in a fixed order:

1. generate the truth with the scenario's own seeded generator;
2. apply the configured faults to each entity, with separate generators;
3. record truth and faults in the ledger;
4. hand the delivery to the sink, on time or on a later arrival day.

Because every step is seeded from (base seed, scenario, day), rerunning a day
reproduces exactly the same truth, faults and delivery.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Protocol

import numpy as np

from desim.faults import FaultInjector
from desim.ledger import FaultRecord, TruthLedger
from desim.rng import rng_for

Rows = list[dict[str, Any]]


class Scenario(Protocol):
    """A data source to simulate: one market, one set of entities."""

    name: str
    keys: Mapping[str, str]
    """Entity name -> field that identifies its records."""

    def generate(self, day: date, rng: np.random.Generator) -> dict[str, Rows]:
        """Return what really happened on ``day``, per entity."""
        ...


class Sink(Protocol):
    """Where delivered records go: a database, files, an API, a stream."""

    def write(self, entity: str, rows: Rows, arrives: date) -> None:
        """Deliver ``rows`` of ``entity``, arriving on the simulated day ``arrives``."""
        ...


@dataclass
class MemorySink:
    """Keeps deliveries in memory, keyed by entity and arrival day. For tests."""

    received: dict[tuple[str, date], Rows] = field(default_factory=dict)

    def write(self, entity: str, rows: Rows, arrives: date) -> None:
        self.received.setdefault((entity, arrives), []).extend(rows)


@dataclass(frozen=True)
class DayResult:
    """Summary of one simulated day."""

    day: date
    truth_counts: dict[str, int]
    delivered_on_time: dict[str, int]
    delivered_late: dict[str, int]
    faults: list[FaultRecord]


def simulate_day(
    scenario: Scenario,
    day: date,
    *,
    base_seed: int,
    ledger: TruthLedger,
    sink: Sink,
    faults: Mapping[str, FaultInjector] | None = None,
) -> DayResult:
    """Generate, break, record and deliver one simulated day of ``scenario``.

    ``faults`` maps entity names to injectors; entities without one are
    delivered exactly as generated.
    """
    faults = faults or {}
    unknown = set(faults) - set(scenario.keys)
    if unknown:
        raise ValueError(f"faults configured for unknown entities: {sorted(unknown)}")

    truth = scenario.generate(day, rng_for(base_seed, scenario.name, day, "generate"))
    missing = set(truth) - set(scenario.keys)
    if missing:
        raise ValueError(f"scenario generated entities without a key: {sorted(missing)}")

    deliveries = {}
    log: list[FaultRecord] = []
    for entity, rows in truth.items():
        injector = faults.get(entity, FaultInjector())
        entity_rng = rng_for(base_seed, scenario.name, day, f"faults-{entity}")
        delivery, entity_log = injector.apply(entity, rows, scenario.keys[entity], day, entity_rng)
        deliveries[entity] = delivery
        log.extend(entity_log)

    ledger.write_day(scenario.name, day, truth, log)

    for entity, delivery in deliveries.items():
        if delivery.on_time:
            sink.write(entity, delivery.on_time, day)
        for arrives, rows in sorted(delivery.delayed.items()):
            sink.write(entity, rows, arrives)

    return DayResult(
        day=day,
        truth_counts={entity: len(rows) for entity, rows in truth.items()},
        delivered_on_time={e: len(d.on_time) for e, d in deliveries.items()},
        delivered_late={e: d.total - len(d.on_time) for e, d in deliveries.items()},
        faults=log,
    )
