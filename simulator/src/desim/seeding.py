"""Reproducible seeds per scenario and simulated day.

Every random choice in the simulator comes from a generator seeded with
``derive_seed``. The same base seed, scenario and day always give the same
seed, on any machine and in any Python version, so a simulated day can be
regenerated exactly. Different scenarios or days get unrelated seeds.
"""

import hashlib
from datetime import date

_SEED_BYTES = 8  # 64-bit seeds, accepted by numpy and the standard library


def derive_seed(base_seed: int, scenario: str, day: date) -> int:
    """Return a stable 64-bit seed for one scenario on one simulated day.

    Uses SHA-256 rather than Python's built-in ``hash``, which is randomized
    per process for strings and would break reproducibility.

    Raises:
        ValueError: if ``base_seed`` is negative or ``scenario`` is blank.
    """
    if base_seed < 0:
        raise ValueError("base_seed must be non-negative")
    if not scenario.strip():
        raise ValueError("scenario must not be blank")

    key = f"{base_seed}|{scenario}|{day.isoformat()}".encode()
    digest = hashlib.sha256(key).digest()
    return int.from_bytes(digest[:_SEED_BYTES], "big")
