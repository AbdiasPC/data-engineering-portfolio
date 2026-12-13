"""Clickstream compaction: raw JSON event files into bronze Parquet.

The website delivers many small gzipped JSON Lines files per day, partitioned
by arrival (``dt=``/``hour=``). Compaction turns each day's files into one
typed Parquet file in the lake::

    raw:    dt=2026-09-03/hour=14/events-2026-09-03-14.json.gz  (and late-from-…)
    bronze: bronze/clickstream/dt=2026-09-03/part-<fingerprint>.parquet
            bronze/clickstream/dt=2026-09-03/_manifest.json

Rules:

* **Arrival partitioning is kept.** Late events stay in the day they arrived,
  with their original ``event_ts``; silver decides how to treat them.
* **Duplicates are kept.** Bronze records what was delivered; silver
  deduplicates on ``event_id``.
* **Schema versions are unified.** Version 1 events get ``app_version`` null.
* **Bad lines are quarantined, never dropped silently.** Lines that aren't
  valid JSON or miss required fields go to ``bronze/clickstream_rejects/``
  and are counted in the manifest.
* **Only changed days are rewritten.** Raw files are write-once, so a day
  whose file listing matches the ``source_files`` in its manifest is skipped
  from the listing alone, without downloading anything. When late files arrive
  for a day, its files are downloaded in parallel, the day is rewritten, the
  manifest is replaced, and the old Parquet file is deleted. ``--force``
  rewrites every day (for example after a raw file was replaced in place).

Run it from the command line::

    python -m retail.compact --raw file://data/raw/clickstream --lake file://data/lake
"""

import argparse
import gzip
import hashlib
import io
import json
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import polars as pl

from dataplat.lake import MissingInfrastructure, ObjectStore, open_store
from retail import ops

BRONZE = "bronze/clickstream"
REJECTS = "bronze/clickstream_rejects"
COMPACTOR_VERSION = "1.1.0"
DOWNLOAD_WORKERS = 16  # raw files are small; downloads are round-trip bound
DAY_WORKERS = 8

SCHEMA: dict[str, pl.DataType] = {
    "event_id": pl.String,
    "event_type": pl.String,
    "event_ts": pl.Datetime("us"),
    "session_id": pl.String,
    "anonymous_id": pl.String,
    "customer_unique_id": pl.String,
    "product_id": pl.String,
    "order_id": pl.String,
    "page": pl.String,
    "device": pl.String,
    "utm_source": pl.String,
    "utm_medium": pl.String,
    "schema_version": pl.Int64,
    "app_version": pl.String,
}
REQUIRED = ("event_id", "event_type", "event_ts", "session_id", "schema_version")


@dataclass(frozen=True)
class DayResult:
    dt: str
    status: str  # "compacted" or "unchanged"
    rows: int
    rejected: int
    files_in: int
    started_at: datetime | None = None
    ended_at: datetime | None = None


def _days(raw: ObjectStore) -> dict[str, list[str]]:
    days: dict[str, list[str]] = {}
    for key in raw.list("dt="):
        if key.endswith(".json.gz"):
            days.setdefault(key.split("/", 1)[0].removeprefix("dt="), []).append(key)
    return days


def _download(raw: ObjectStore, keys: list[str]) -> dict[str, bytes]:
    with ThreadPoolExecutor(max_workers=DOWNLOAD_WORKERS) as pool:
        return dict(zip(keys, pool.map(raw.get, keys), strict=True))


def _fingerprint(contents: dict[str, bytes]) -> str:
    digest = hashlib.sha256()
    for key in sorted(contents):
        digest.update(key.encode())
        digest.update(hashlib.sha256(contents[key]).digest())
    return digest.hexdigest()


def _parse(contents: dict[str, bytes]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    good, bad = [], []
    for key in sorted(contents):
        for number, line in enumerate(gzip.decompress(contents[key]).decode("utf-8").splitlines()):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
                missing = [f for f in REQUIRED if event.get(f) is None]
                if missing:
                    raise ValueError(f"missing {missing}")
                event_ts = datetime.fromisoformat(event["event_ts"])
            except (ValueError, TypeError) as error:
                bad.append({"source_file": key, "line": number + 1, "error": str(error),
                            "raw": line})  # fmt: skip
                continue
            row = {name: event.get(name) for name in SCHEMA}
            row["event_ts"] = event_ts
            row["_source_file"] = key
            good.append(row)
    return good, bad


def _to_frame(rows: list[dict[str, Any]], dt: str, run_id: str, now: datetime) -> pl.DataFrame:
    df = pl.DataFrame(rows, schema={**SCHEMA, "_source_file": pl.String})
    return df.with_columns(
        pl.lit(dt).str.to_date().alias("_arrival_dt"),
        pl.lit(run_id).alias("_run_id"),
        pl.lit(now).alias("_compacted_at"),
    ).sort("event_ts", "event_id")


def compact_day(raw: ObjectStore, lake: ObjectStore, dt: str, keys: list[str],
                run_id: str, force: bool = False) -> DayResult:  # fmt: skip
    """Compact one arrival day, unless its input is unchanged since the last run."""
    try:
        return _compact_day(raw, lake, dt, keys, run_id, force)
    except BaseException as error:
        ops.tag(error, *ops.clickstream_hop())
        raise


def _compact_day(raw: ObjectStore, lake: ObjectStore, dt: str, keys: list[str],
                 run_id: str, force: bool) -> DayResult:  # fmt: skip
    started_at = datetime.now(UTC)
    manifest_key = f"{BRONZE}/dt={dt}/_manifest.json"
    previous = json.loads(lake.get(manifest_key)) if lake.exists(manifest_key) else None
    if previous and not force and previous.get("source_files") == sorted(keys):
        return DayResult(dt, "unchanged", previous["row_count"], previous["rejected"], len(keys))

    contents = _download(raw, keys)
    fingerprint = _fingerprint(contents)
    if previous and previous["fingerprint"] == fingerprint and not force:
        return DayResult(dt, "unchanged", previous["row_count"], previous["rejected"], len(keys))

    now = datetime.now(UTC)
    good, bad = _parse(contents)
    part = f"part-{fingerprint[:16]}.parquet"
    buffer = io.BytesIO()
    _to_frame(good, dt, run_id, now).write_parquet(buffer, compression="zstd")
    lake.put(f"{BRONZE}/dt={dt}/{part}", buffer.getvalue())

    rejects_key = f"{REJECTS}/dt={dt}/rejects-{fingerprint[:16]}.jsonl"
    if bad:
        lake.put(rejects_key, "".join(json.dumps(b) + "\n" for b in bad).encode())

    versions = sorted({r["schema_version"] for r in good})
    manifest = {
        "dt": dt,
        "run_id": run_id,
        "compacted_at": now.isoformat(),
        "fingerprint": fingerprint,
        "source_files": sorted(keys),
        "files": [part],
        "row_count": len(good),
        "rejected": len(bad),
        "rejects_file": rejects_key if bad else None,
        "schema_versions": versions,
        "compactor_version": COMPACTOR_VERSION,
    }
    lake.put(manifest_key, json.dumps(manifest, indent=2).encode())

    if previous:  # the new manifest is in place; old outputs are no longer referenced
        for old in previous["files"]:
            if old != part:
                lake.delete(f"{BRONZE}/dt={dt}/{old}")
        if previous.get("rejects_file") and previous["rejects_file"] != manifest["rejects_file"]:
            lake.delete(previous["rejects_file"])
    return DayResult(dt, "compacted", len(good), len(bad), len(keys), started_at, datetime.now(UTC))


Report = Callable[[DayResult], None]


def compact_all(
    raw: ObjectStore,
    lake: ObjectStore,
    force: bool = False,
    run_id: str | None = None,
    on_result: Report | None = None,
) -> list[DayResult]:
    """Compact every arrival day in the raw store that changed since the last run.

    Days are checked in parallel; results come back (and ``on_result`` is
    called) in day order, as soon as each day and the ones before it are done.
    """
    run_id = run_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%S%f")
    days = sorted(_days(raw).items())
    results = []
    with ThreadPoolExecutor(max_workers=DAY_WORKERS) as pool:
        futures = [
            pool.submit(compact_day, raw, lake, dt, keys, run_id, force) for dt, keys in days
        ]
        for future in futures:
            results.append(future.result())
            if on_result:
                on_result(results[-1])
    return results


def read_bronze(lake: ObjectStore, dt: str | None = None) -> pl.DataFrame:
    """Read compacted events through their manifests (for checks and tests)."""
    frames = []
    for key in lake.list(f"{BRONZE}/"):
        if key.endswith("_manifest.json") and (dt is None or f"/dt={dt}/" in key):
            manifest = json.loads(lake.get(key))
            for name in manifest["files"]:
                path = key.rsplit("/", 1)[0] + "/" + name
                frames.append(pl.read_parquet(io.BytesIO(lake.get(path))))
    return pl.concat(frames) if frames else pl.DataFrame()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw", default="file://data/raw/clickstream")
    parser.add_argument("--lake", default="file://data/lake")
    parser.add_argument("--force", action="store_true", help="rewrite every day")
    args = parser.parse_args(argv)

    try:
        raw, lake = open_store(args.raw), open_store(args.lake)
    except MissingInfrastructure as error:
        raise SystemExit(str(error)) from error
    recorder = ops.Recorder(lake, "compact")

    def report(result: DayResult) -> None:
        _report(result)
        recorder.add(ops.compact_step(result))

    with recorder.recording():
        results = compact_all(raw, lake, args.force, on_result=report)
        if not any(r.status == "compacted" for r in results):
            recorder.add(ops.nothing_new("compact", *ops.clickstream_hop(), recorder.started_at))
    if not results:
        print("No raw clickstream files found.")
    else:
        changed = sum(r.status == "compacted" for r in results)
        print(f"{len(results)} day(s) checked, {changed} compacted")


def _report(r: DayResult) -> None:
    rejected = f", {r.rejected} rejected" if r.rejected else ""
    line = f"dt={r.dt}: {r.status:>9}, {r.rows:>7,} events from {r.files_in} file(s){rejected}"
    print(line, flush=True)


if __name__ == "__main__":
    main()
