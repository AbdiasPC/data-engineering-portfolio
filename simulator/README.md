# Simulator

A shared, deterministic data simulator that every scenario plugs into. It produces realistic source data **and** a record of what really happened, so each pipeline can be tested against the truth instead of against itself.

## Building blocks

| Component | Job | Status |
|---|---|---|
| Seeding (`seeding.py`, `rng.py`) | One base seed; an independent generator per scenario, day and stream; reproducible IDs | Done |
| Simulation clock (`clock.py`) | Advances simulated time; nothing reads the real clock; resumable | Done |
| Truth ledger (`ledger.py`) | Records what really happened and every fault, per day, written atomically | Done |
| Fault injector (`faults.py`) | Drops, empty fields, duplicates and late arrivals; seeded and logged | Done |
| Day runner (`scenario.py`) | Generates, breaks, records and delivers one simulated day of a scenario | Done |
| Distributions | Seasonal arrivals, skewed order values, long-tail product popularity | Built inside scenario 01 (`retail.clickstream`); move here when a second scenario needs them |
| More faults | Schema changes, transport errors, file-level problems | Planned (scenario 01's schema change is hand-written in `retail.clickstream`) |
| Sinks | Database writes, event files, partner files, mock APIs, telemetry streams | Database and event-file sinks built inside scenario 01 (`retail.replay`, `retail.clickstream`); `MemorySink` here for tests; the rest planned |

## How a simulated day runs

```python
from desim import FaultInjector, FaultSpec, MemorySink, TruthLedger, simulate_day

result = simulate_day(
    my_scenario,  # says what really happened, per entity
    day,
    base_seed=2026,
    ledger=TruthLedger("data/ledger"),
    sink=MemorySink(),  # later: Postgres, S3 files, a mock API...
    faults={"orders": FaultInjector([FaultSpec("duplicate", 0.05)])},
)
```

1. The scenario generates the truth with its own seeded generator.
2. The fault injector breaks delivery per entity, with separate generators.
3. The ledger records truth and faults.
4. The sink receives what a real source would deliver: on time, or on a later day.

A scenario only implements `generate(day, rng)` and declares the key field of each entity. See `tests/test_scenario.py` for a complete small example.

## Design rules

- **Deterministic:** the same seed and simulated day always produce the same data, on a laptop, in CI or in AWS.
- **Truth before faults:** the ledger records the correct data first; faults only change what gets delivered.
- **Every fault is logged:** a test can always explain what was broken and check that the pipeline caught it.
