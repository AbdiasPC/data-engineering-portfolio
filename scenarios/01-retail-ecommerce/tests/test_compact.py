import gzip
import json
from collections import Counter
from datetime import date

import polars as pl
import pytest
from moto import mock_aws
from test_clickstream import synthetic_shop

from dataplat.lake import LocalStore, open_store
from desim import TruthLedger, simulate_day
from retail.clickstream import FAULTS, Clickstream, FileSink, read_events
from retail.compact import BRONZE, REJECTS, SCHEMA, compact_all, read_bronze


@pytest.fixture
def raw(tmp_path):
    """Three days of clickstream files with duplicates and late arrivals."""
    root = tmp_path / "raw"
    scenario = Clickstream(synthetic_shop(), scale=0.3)
    for d in range(3):
        simulate_day(scenario, date(2026, 9, 1 + d), base_seed=11,
                     ledger=TruthLedger(tmp_path / "ledger"), sink=FileSink(root),
                     faults=FAULTS)  # fmt: skip
    return LocalStore(root)


@pytest.fixture
def lake(tmp_path):
    return LocalStore(tmp_path / "lake")


def test_every_delivered_event_lands_in_bronze_once_per_delivery(raw, lake):
    results = compact_all(raw, lake)
    assert {r.status for r in results} == {"compacted"}
    bronze = read_bronze(lake)
    delivered = Counter(e["event_id"] for e in read_events(raw.root))
    assert Counter(bronze["event_id"].to_list()) == delivered  # duplicates kept
    assert sum(r.rows for r in results) == bronze.height


def test_bronze_is_typed_and_unifies_schema_versions(raw, lake):
    compact_all(raw, lake)
    bronze = read_bronze(lake)
    for name, dtype in SCHEMA.items():
        assert bronze.schema[name] == dtype
    assert {"_source_file", "_arrival_dt", "_run_id", "_compacted_at"} <= set(bronze.columns)
    v1 = bronze.filter(pl.col("schema_version") == 1)
    v2 = bronze.filter(pl.col("schema_version") == 2)
    assert v1["app_version"].null_count() == v1.height
    assert v2["app_version"].null_count() == 0


def test_late_events_stay_in_their_arrival_day(raw, lake):
    compact_all(raw, lake)
    bronze = read_bronze(lake)
    late = bronze.filter(pl.col("event_ts").dt.date() < pl.col("_arrival_dt"))
    assert late.height > 0
    assert late["_source_file"].str.contains("late-from-").all()


def test_second_run_skips_unchanged_days(raw, lake):
    compact_all(raw, lake)
    before = {k: lake.get(k) for k in lake.list()}
    results = compact_all(raw, lake)
    assert {r.status for r in results} == {"unchanged"}
    assert {k: lake.get(k) for k in lake.list()} == before


class CountingStore:
    """A raw store that counts downloads, to check what a run had to read."""

    def __init__(self, store):
        self.store, self.gets = store, Counter()

    def get(self, key):
        self.gets[key] += 1
        return self.store.get(key)

    def __getattr__(self, name):
        return getattr(self.store, name)


def test_unchanged_days_are_skipped_without_downloading(raw, lake):
    compact_all(raw, lake)
    counting = CountingStore(raw)
    assert {r.status for r in compact_all(counting, lake)} == {"unchanged"}
    assert sum(counting.gets.values()) == 0


def test_a_new_file_downloads_only_its_day(raw, lake):
    compact_all(raw, lake)
    day = "2026-09-02"
    raw.put(f"dt={day}/hour=00/late-from-2026-08-31.json.gz", gzip.compress(b""))
    counting = CountingStore(raw)
    compact_all(counting, lake)
    assert {k.split("/", 1)[0] for k in counting.gets} == {f"dt={day}"}
    assert all(n == 1 for n in counting.gets.values())


def test_raw_files_are_write_once_so_a_replaced_file_needs_force(raw, lake):
    compact_all(raw, lake)
    day = "2026-09-02"
    key = next(k for k in raw.list(f"dt={day}/") if k.endswith(".json.gz"))
    raw.put(key, gzip.compress(b""))
    assert {r.dt: r.status for r in compact_all(raw, lake)}[day] == "unchanged"
    assert {r.dt: r.status for r in compact_all(raw, lake, force=True)}[day] == "compacted"


def test_results_are_reported_in_day_order(raw, lake):
    seen = []
    results = compact_all(raw, lake, on_result=seen.append)
    assert seen == results
    assert [r.dt for r in seen] == sorted(r.dt for r in seen)


def test_new_late_file_rewrites_its_day_and_removes_the_old_part(raw, lake):
    compact_all(raw, lake)
    day = "2026-09-02"
    old_manifest = json.loads(lake.get(f"{BRONZE}/dt={day}/_manifest.json"))
    extra = {"event_id": "late-1", "event_type": "page_view", "event_ts": "2026-08-31T10:00:00",
             "session_id": "s", "schema_version": 1}  # fmt: skip
    raw.put(f"dt={day}/hour=00/late-from-2026-08-31.json.gz",
            gzip.compress((json.dumps(extra) + "\n").encode()))  # fmt: skip

    results = {r.dt: r.status for r in compact_all(raw, lake)}
    assert results[day] == "compacted"
    assert {s for dt, s in results.items() if dt != day} == {"unchanged"}
    new_manifest = json.loads(lake.get(f"{BRONZE}/dt={day}/_manifest.json"))
    assert new_manifest["row_count"] == old_manifest["row_count"] + 1
    parts = [k for k in lake.list(f"{BRONZE}/dt={day}/") if k.endswith(".parquet")]
    assert [p.rsplit("/", 1)[1] for p in parts] == new_manifest["files"]
    assert "late-1" in read_bronze(lake, day)["event_id"].to_list()


def test_bad_lines_are_quarantined_and_counted(raw, lake):
    day = "2026-09-01"
    lines = [
        "{not json",
        json.dumps({"event_type": "page_view"}),  # missing required fields
        json.dumps(
            {
                "event_id": "x",
                "event_type": "page_view",
                "event_ts": "yesterday",
                "session_id": "s",
                "schema_version": 1,
            }
        ),
        json.dumps(
            {
                "event_id": "ok-1",
                "event_type": "page_view",
                "event_ts": "2026-09-01T09:00:00",
                "session_id": "s",
                "schema_version": 1,
            }
        ),
    ]
    raw.put(f"dt={day}/hour=09/broken.json.gz", gzip.compress("\n".join(lines).encode()))
    result = {r.dt: r for r in compact_all(raw, lake)}[day]
    assert result.rejected == 3
    manifest = json.loads(lake.get(f"{BRONZE}/dt={day}/_manifest.json"))
    rejects = lake.get(manifest["rejects_file"]).decode().splitlines()
    assert len(rejects) == 3 and all(json.loads(r)["source_file"].endswith("broken.json.gz")
                                     for r in rejects)  # fmt: skip
    assert manifest["rejects_file"].startswith(REJECTS)
    assert "ok-1" in read_bronze(lake, day)["event_id"].to_list()


def test_force_rewrites_everything(raw, lake):
    compact_all(raw, lake)
    assert {r.status for r in compact_all(raw, lake, force=True)} == {"compacted"}


def test_empty_raw_store_compacts_nothing(tmp_path, lake):
    assert compact_all(LocalStore(tmp_path / "empty"), lake) == []
    assert read_bronze(lake).is_empty()


def test_compaction_on_s3(raw, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    with mock_aws():
        s3_raw = open_store("s3://retail-raw/clickstream", create=True)
        for key in raw.list():
            s3_raw.put(key, raw.get(key))
        lake = open_store("s3://retail-lake", create=True)
        compact_all(s3_raw, lake)
        assert {r.status for r in compact_all(s3_raw, lake)} == {"unchanged"}
        assert read_bronze(lake).height == len(read_events(raw.root))
