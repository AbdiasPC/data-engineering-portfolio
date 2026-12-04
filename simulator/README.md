# Simulator

A shared, deterministic data simulator that every scenario plugs into. It produces realistic source data **and** a record of what really happened, so each pipeline can be tested against the truth instead of against itself.

## Building blocks

| Component | Job | Status |
|---|---|---|
| Seeding | One base seed, a derived seed per scenario and simulated day, so every run is reproducible | Done |
| Simulation clock | Advances simulated time; nothing reads the real clock | Planned |
| Distributions | Seasonal arrivals, skewed order values, long-tail product popularity | Planned |
| Truth ledger | Records what really happened, before any faults | Planned |
| Fault injector | Duplicates, late data, schema changes, bad values, transport errors; seeded and logged | Planned |
| Sinks | Database writes, event files, partner files, mock APIs, telemetry streams | Planned |

## Design rules

- **Deterministic:** the same seed and simulated day always produce the same data, on a laptop, in CI or in AWS.
- **Truth before faults:** the ledger records the correct data first; faults only change what gets delivered.
- **Every fault is logged:** a test can always explain what was broken and check that the pipeline caught it.
