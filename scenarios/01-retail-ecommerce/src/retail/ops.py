"""Data operations monitor: what every pipeline run moved, layer by layer.

Every step that moves data between layers records what it did, and a summary
step rolls those records up into one row per execution, layer and table. Both
live in the lake next to the data, and on S3 they're tables in ``data_ops``,
the Glue database every project of the portfolio shares for monitoring. Each
project names its tables ``<project>_<table>``, so this one registers
``retail_step_details`` and ``retail_executions``; every row also carries its
``project``, so one query can union the projects::

    ops/step_details/run_date=…/<execution>__<task>__a<attempt>__<id>.parquet
    ops/executions/run_date=…/<execution>.parquet

**step_details** (``retail_step_details``): one row per hop. The header columns
(``layer``, ``schema_name``, ``table_name``) name the table the hop wrote, so steps
aggregate per execution and table; the ``source_*`` columns name what it read.
Hops recorded:

    task          from                              to
    extract       source.shop.<table>               raw.retail_lake.raw_<table>
    load_bronze   raw.retail_lake.raw_<table>       bronze.retail_lake.bronze_<table>
    compact       raw.retail_lake.raw_clickstream   bronze.retail_lake.bronze_clickstream
    dbt           bronze / silver models            silver.silver.<model>, gold.gold.<model>
    publish       silver.silver.<t>, gold.gold.<t>  silver/gold.retail_lake.<t>

``schema_name`` is where the table lives, which isn't always the layer's name: the
store's tables are in ``shop``, dbt's in the warehouse schemas ``silver`` and
``gold``, and the lake's in the Athena database ``retail_lake``.

**executions** (``retail_executions``): one row per execution, layer, schema and
table, with its status (failed if any step failed, skipped if every step was,
otherwise success), step counts, row totals, inputs and the first error. It's
the baseline for alerts. A task Airflow retried counts its last attempt only;
step_details keeps every attempt for diagnosis.

**test_results** (``retail_test_results``): one row per data quality check per
execution: every dbt test (``kind`` dbt_test), and the checks ``retail.quality``
runs after the build (freshness, and reconciliation against the truth ledger).
Each names the table and column it checked, its severity, status (pass, warn,
fail, error, skipped), failing rows, and what was expected and observed.

**costs** (``retail_costs``): what the account spends, one row per day and
service (``retail.costs``, from Cost Explorer and the Athena workgroup).

An execution is one Airflow DAG run (its run id) or one ``make`` command
(``RETAIL_EXECUTION_ID``, set by the Makefile). Tests and data quality checks
are not steps: they get their own table, keyed by the same execution.

Recording never breaks the data: if writing a record fails, the step warns and
carries on.

Run it from the command line::

    python -m retail.ops record-dbt --lake … --run-results target/run_results.json \\
        --manifest target/manifest.json --warehouse data/warehouse/retail.duckdb --exit-code 0
    python -m retail.ops summarize --lake … [--execution-id ID] [--ops-database data_ops]
"""

import argparse
import io
import json
import os
import re
import sys
import uuid
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl

from retail.lake import ObjectStore, open_store

STEPS = "ops/step_details"
EXECUTIONS = "ops/executions"
CHECKS = "ops/test_results"
COSTS = "ops/costs"
LAKE_SCHEMA = os.environ.get("CATALOG_DATABASE") or "retail_lake"  # the lake's tables in Athena
PROJECT = "retail"  # names this project's monitoring tables: retail_executions, ...
OPS_DATABASE = "data_ops"  # the Glue database every project's monitoring tables share
LEGACY_TABLES = ("ops_step_details", "ops_executions")  # where they lived first, in retail_lake

Ref = tuple[str, str, str]  # (layer, schema, table)
WILDCARD: Ref = ("*", "*", "*")  # a task that failed before it knew which table

STEP_SCHEMA: dict[str, pl.DataType] = {
    "project": pl.String,
    "execution_id": pl.String,
    "step_id": pl.String,
    "attempt": pl.Int64,
    "orchestrator": pl.String,
    "pipeline": pl.String,
    "task": pl.String,
    "layer": pl.String,
    "schema_name": pl.String,
    "table_name": pl.String,
    "source_layer": pl.String,
    "source_schema": pl.String,
    "source_table": pl.String,
    "inputs": pl.String,
    "status": pl.String,
    "started_at": pl.Datetime("us"),
    "ended_at": pl.Datetime("us"),
    "duration_seconds": pl.Float64,
    "rows_in": pl.Int64,
    "rows_out": pl.Int64,
    "rows_rejected": pl.Int64,
    "bytes_out": pl.Int64,
    "run_id": pl.String,
    "partition": pl.String,
    "watermark_from": pl.Datetime("us"),
    "watermark_to": pl.Datetime("us"),
    "error": pl.String,
    "recorded_at": pl.Datetime("us"),
}

EXECUTION_SCHEMA: dict[str, pl.DataType] = {
    "project": pl.String,
    "execution_id": pl.String,
    "orchestrator": pl.String,
    "pipeline": pl.String,
    "layer": pl.String,
    "schema_name": pl.String,
    "table_name": pl.String,
    "status": pl.String,
    "tasks": pl.String,
    "inputs": pl.String,
    "started_at": pl.Datetime("us"),
    "ended_at": pl.Datetime("us"),
    "duration_seconds": pl.Float64,
    "steps": pl.Int64,
    "steps_succeeded": pl.Int64,
    "steps_failed": pl.Int64,
    "steps_skipped": pl.Int64,
    "attempts": pl.Int64,
    "rows_in": pl.Int64,
    "rows_out": pl.Int64,
    "rows_rejected": pl.Int64,
    "bytes_out": pl.Int64,
    "first_error": pl.String,
    "summarized_at": pl.Datetime("us"),
}


CHECK_SCHEMA: dict[str, pl.DataType] = {
    "project": pl.String,
    "execution_id": pl.String,
    "check_id": pl.String,
    "attempt": pl.Int64,
    "orchestrator": pl.String,
    "pipeline": pl.String,
    "kind": pl.String,  # dbt_test | freshness | reconciliation
    "check_name": pl.String,
    "test_type": pl.String,  # not_null, unique, relationships, ..., or the kind
    "layer": pl.String,
    "schema_name": pl.String,
    "table_name": pl.String,
    "column_name": pl.String,
    "severity": pl.String,  # error | warn
    "status": pl.String,  # pass | warn | fail | error | skipped
    "failures": pl.Int64,
    "expected": pl.String,
    "observed": pl.String,
    "checked_day": pl.Date,  # the simulated day a freshness or reconciliation check is about
    "started_at": pl.Datetime("us"),
    "ended_at": pl.Datetime("us"),
    "duration_seconds": pl.Float64,
    "message": pl.String,
    "recorded_at": pl.Datetime("us"),
}

COST_SCHEMA: dict[str, pl.DataType] = {
    "project": pl.String,
    "cost_date": pl.Date,
    "source": pl.String,  # cost_explorer | athena
    "service": pl.String,
    "cost_usd": pl.Float64,
    "usage_amount": pl.Float64,
    "usage_unit": pl.String,
    "queries": pl.Int64,
    "bytes_scanned": pl.Int64,
    "collected_at": pl.Datetime("us"),
}


def _utc(value: datetime | str | None) -> datetime | None:
    """Naive UTC, the way Athena reads Parquet timestamps."""
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return value


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


# --- the execution a step belongs to -------------------------------------------------


@dataclass(frozen=True)
class Context:
    execution_id: str
    orchestrator: str
    pipeline: str
    attempt: int

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "Context":
        """Airflow sets AIRFLOW_CTX_* for every task; the Makefile sets RETAIL_EXECUTION_ID."""
        env = os.environ if env is None else env
        airflow_run = env.get("AIRFLOW_CTX_DAG_RUN_ID")
        execution = env.get("RETAIL_EXECUTION_ID") or airflow_run
        if not execution:
            execution = f"manual-{_now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
        orchestrator = env.get("RETAIL_ORCHESTRATOR") or ("airflow" if airflow_run else "manual")
        return cls(
            execution_id=execution,
            orchestrator=orchestrator,
            pipeline=env.get("AIRFLOW_CTX_DAG_ID") or env.get("RETAIL_PIPELINE") or "retail",
            attempt=int(env.get("AIRFLOW_CTX_TRY_NUMBER") or 1),
        )

    @property
    def file_id(self) -> str:
        return safe_id(self.execution_id)


def safe_id(execution_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", execution_id)


# --- steps ------------------------------------------------------------------------------


@dataclass
class Step:
    task: str
    target: Ref
    inputs: list[Ref]
    status: str  # success | failed | skipped
    started_at: datetime | None = None
    ended_at: datetime | None = None
    rows_in: int | None = None
    rows_out: int | None = None
    rows_rejected: int | None = None
    bytes_out: int | None = None
    run_id: str | None = None
    partition: str | None = None
    watermark_from: datetime | None = None
    watermark_to: datetime | None = None
    error: str | None = None
    step_id: str = field(default_factory=lambda: uuid.uuid4().hex)

    def row(self, ctx: Context, recorded_at: datetime) -> dict:
        started, ended = _utc(self.started_at) or recorded_at, _utc(self.ended_at) or recorded_at
        distinct = lambda values: ", ".join(dict.fromkeys(values))  # noqa: E731 (keeps order)
        layer, schema, table = self.target
        return {
            "project": PROJECT,
            "execution_id": ctx.execution_id,
            "step_id": self.step_id,
            "attempt": ctx.attempt,
            "orchestrator": ctx.orchestrator,
            "pipeline": ctx.pipeline,
            "task": self.task,
            "layer": layer,
            "schema_name": schema,
            "table_name": table,
            "source_layer": distinct(i[0] for i in self.inputs) or None,
            "source_schema": distinct(i[1] for i in self.inputs) or None,
            "source_table": distinct(i[2] for i in self.inputs) or None,
            "inputs": distinct(f"{i[1]}.{i[2]}" for i in self.inputs) or None,
            "status": self.status,
            "started_at": started,
            "ended_at": ended,
            "duration_seconds": (ended - started).total_seconds(),
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "rows_rejected": self.rows_rejected,
            "bytes_out": self.bytes_out,
            "run_id": self.run_id,
            "partition": self.partition,
            "watermark_from": _utc(self.watermark_from),
            "watermark_to": _utc(self.watermark_to),
            "error": self.error[:2000] if self.error else None,
            "recorded_at": recorded_at,
        }


def steps_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=STEP_SCHEMA, orient="row")


class Recorder:
    """Collects one task's steps and writes them to the lake as one Parquet file."""

    def __init__(self, lake: ObjectStore, task: str, ctx: Context | None = None) -> None:
        self.lake, self.task = lake, task
        self.ctx = ctx or Context.from_env()
        self.steps: list[Step] = []
        self.started_at = _now()

    def add(self, step: Step | None) -> None:
        if step is not None:
            self.steps.append(step)

    def collect(self, make_step: Callable) -> Callable:
        """A result callback that records the step ``make_step`` builds from each result."""
        return lambda result: self.add(make_step(result))

    def failed(self, error: BaseException, target: Ref | None = None, inputs=()) -> None:
        self.add(Step(self.task, target or getattr(error, "ops_target", WILDCARD),
                      list(getattr(error, "ops_inputs", inputs)), "failed",
                      started_at=getattr(error, "ops_started_at", self.started_at),
                      ended_at=_now(), error=f"{type(error).__name__}: {error}"))  # fmt: skip

    def flush(self) -> str | None:
        """Write the steps; returns the key, or None if there was nothing to write."""
        if not self.steps:
            return None
        recorded_at = _now()
        frame = steps_frame([s.row(self.ctx, recorded_at) for s in self.steps])
        key = (
            f"{STEPS}/run_date={recorded_at.date().isoformat()}/"
            f"{self.ctx.file_id}__{self.task}__a{self.ctx.attempt}__{uuid.uuid4().hex[:8]}.parquet"
        )
        buffer = io.BytesIO()
        frame.write_parquet(buffer, compression="zstd")
        self.lake.put(key, buffer.getvalue())
        self.steps = []
        return key

    @contextmanager
    def recording(self) -> Iterator["Recorder"]:
        """Record a failure if the task raises, and write the steps either way."""
        try:
            yield self
        except BaseException as error:
            if not isinstance(error, (KeyboardInterrupt, GeneratorExit)):
                self.failed(error)
            raise
        finally:
            try:
                self.flush()
            except Exception as error:  # monitoring must never break the data
                print(f"warning: could not record {self.task} steps: {error}", file=sys.stderr)


def tag(error: BaseException, target: Ref, inputs: Iterable[Ref] = (), started_at=None) -> None:
    """Say which table a step was working on when it failed (read by Recorder.failed)."""
    if not hasattr(error, "ops_target"):
        error.ops_target = target
        error.ops_inputs = list(inputs)
        error.ops_started_at = started_at


# --- what each task moved ---------------------------------------------------------------


def lake_ref(layer: str, table: str) -> Ref:
    return (layer, LAKE_SCHEMA, table)


def extract_target(table: str) -> tuple[Ref, list[Ref]]:
    return lake_ref("raw", f"raw_{table}"), [("source", "shop", table)]


def load_target(table: str) -> tuple[Ref, list[Ref]]:
    return lake_ref("bronze", f"bronze_{table}"), [lake_ref("raw", f"raw_{table}")]


CLICKSTREAM_HOP: tuple[Ref, list[Ref]] = (
    lake_ref("bronze", "bronze_clickstream"),
    [lake_ref("raw", "raw_clickstream")],
)


def publish_target(layer: str, table: str) -> tuple[Ref, list[Ref]]:
    return lake_ref(layer, table), [(layer, layer, table)]


def extract_step(result) -> Step:
    target, inputs = extract_target(result.table)
    return Step("extract", target, inputs, "success", result.started_at, result.ended_at,
                rows_in=result.rows, rows_out=result.rows, rows_rejected=0,
                bytes_out=result.bytes, run_id=result.run_id,
                partition=result.prefix.split("/")[3] if result.prefix.count("/") >= 3 else None,
                watermark_from=result.wm_from, watermark_to=result.wm_to)  # fmt: skip


def load_step(result) -> Step | None:
    if result.status != "loaded":  # bronze already had it: nothing moved
        return None
    target, inputs = load_target(result.table)
    return Step("load_bronze", target, inputs, "success", result.started_at, result.ended_at,
                rows_in=result.rows, rows_out=result.rows, rows_rejected=0,
                bytes_out=result.bronze_bytes, run_id=result.run_id,
                partition=result.prefix.split("/")[3])  # fmt: skip


def compact_step(result) -> Step | None:
    if result.status != "compacted":
        return None
    target, inputs = CLICKSTREAM_HOP
    return Step("compact", target, inputs, "success", result.started_at, result.ended_at,
                rows_in=result.rows + result.rejected, rows_out=result.rows,
                rows_rejected=result.rejected, partition=f"dt={result.dt}")  # fmt: skip


def nothing_new(task: str, target: Ref, inputs: list[Ref], started_at: datetime) -> Step:
    """A task that ran and found nothing to move: skipped, not missing."""
    return Step(task, target, inputs, "skipped", started_at, _now(), rows_in=0, rows_out=0)


def publish_step(report) -> Step:
    target, inputs = publish_target(report.layer, report.table)
    return Step("publish", target, inputs, "success", report.started_at, report.ended_at,
                rows_in=report.rows, rows_out=report.rows, rows_rejected=0,
                bytes_out=report.bytes)  # fmt: skip


# --- data quality checks ------------------------------------------------------------


@dataclass
class Check:
    kind: str  # dbt_test | freshness | reconciliation
    name: str
    target: Ref
    status: str  # pass | warn | fail | error | skipped
    severity: str = "error"
    test_type: str | None = None
    column: str | None = None
    failures: int | None = None
    expected: str | None = None
    observed: str | None = None
    checked_day: date | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    message: str | None = None
    check_id: str = field(default_factory=lambda: uuid.uuid4().hex)

    def row(self, ctx: Context, recorded_at: datetime) -> dict:
        started, ended = _utc(self.started_at) or recorded_at, _utc(self.ended_at) or recorded_at
        layer, schema, table = self.target
        return {
            "project": PROJECT,
            "execution_id": ctx.execution_id,
            "check_id": self.check_id,
            "attempt": ctx.attempt,
            "orchestrator": ctx.orchestrator,
            "pipeline": ctx.pipeline,
            "kind": self.kind,
            "check_name": self.name,
            "test_type": self.test_type or self.kind,
            "layer": layer,
            "schema_name": schema,
            "table_name": table,
            "column_name": self.column,
            "severity": self.severity,
            "status": self.status,
            "failures": self.failures,
            "expected": self.expected,
            "observed": self.observed,
            "checked_day": self.checked_day,
            "started_at": started,
            "ended_at": ended,
            "duration_seconds": (ended - started).total_seconds(),
            "message": self.message[:2000] if self.message else None,
            "recorded_at": recorded_at,
        }

    @property
    def failed(self) -> bool:
        """Fails the run: an error-severity check that didn't pass."""
        return self.severity == "error" and self.status in ("fail", "error")


def checks_frame(rows: list[dict]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=CHECK_SCHEMA, orient="row")


def write_checks(lake: ObjectStore, task: str, checks: list[Check],
                 ctx: Context | None = None) -> str | None:  # fmt: skip
    """Write one task's checks as one Parquet file; returns the key (None if none)."""
    if not checks:
        return None
    ctx = ctx or Context.from_env()
    recorded_at = _now()
    frame = checks_frame([c.row(ctx, recorded_at) for c in checks])
    key = (
        f"{CHECKS}/run_date={recorded_at.date().isoformat()}/"
        f"{ctx.file_id}__{task}__a{ctx.attempt}__{uuid.uuid4().hex[:8]}.parquet"
    )
    buffer = io.BytesIO()
    frame.write_parquet(buffer, compression="zstd")
    lake.put(key, buffer.getvalue())
    return key


def _tested_node(node: dict, manifest: dict) -> dict | None:
    """The model, seed or source a dbt test is about."""
    nodes, sources = manifest.get("nodes", {}), manifest.get("sources", {})
    attached = node.get("attached_node")
    if attached and attached in nodes:
        return nodes[attached]
    for dep in node.get("depends_on", {}).get("nodes", []):
        if dep in nodes or dep in sources:
            return nodes.get(dep) or sources.get(dep)
    return None


def dbt_checks(run_results: dict, manifest: dict) -> list[Check]:
    """One check per dbt test in the run, with the table and column it tested."""
    checks = []
    for result in run_results.get("results", []):
        uid = result["unique_id"]
        if not uid.startswith("test."):
            continue
        node = manifest["nodes"].get(uid, {})
        tested = _tested_node(node, manifest)
        if tested:
            name = tested.get("alias") or tested.get("identifier") or tested["name"]
            target: Ref = (tested["schema"], tested["schema"], name)
        else:
            target = WILDCARD
        timing = {t["name"]: t for t in result.get("timing", [])}
        window = timing.get("execute") or timing.get("compile") or {}
        meta = node.get("test_metadata") or {}
        status = result["status"]
        checks.append(Check(
            "dbt_test", node.get("name", uid), target, status,
            severity=str(node.get("config", {}).get("severity", "error")).lower(),
            test_type=meta.get("name", "singular"),
            column=node.get("column_name") or meta.get("kwargs", {}).get("column_name"),
            failures=result.get("failures"),
            started_at=_utc(window.get("started_at")), ended_at=_utc(window.get("completed_at")),
            message=result.get("message") if status != "pass" else None,
        ))  # fmt: skip
    return checks


# --- dbt: one step per model and seed, from its run results -----------------------------

_BRONZE_RDS = re.compile(r"bronze_rds\(\s*['\"](\w+)['\"]\s*\)")
_STATUS = {"success": "success", "pass": "success", "error": "failed", "fail": "failed"}


def _dbt_inputs(node: dict, manifest: dict) -> list[Ref]:
    raw = node.get("raw_code") or node.get("raw_sql") or ""
    inputs = [lake_ref("bronze", f"bronze_{t}") for t in _BRONZE_RDS.findall(raw)]
    if "bronze_clickstream(" in raw:
        inputs.append(lake_ref("bronze", "bronze_clickstream"))
    for dep in node.get("depends_on", {}).get("nodes", []):
        other = manifest.get("nodes", {}).get(dep) or manifest.get("sources", {}).get(dep)
        if other:
            name = other.get("alias") or other.get("identifier") or other["name"]
            inputs.append((other["schema"], other["schema"], name))
    return inputs


def _row_counts(warehouse: str | Path | None, refs: list[Ref]) -> dict[Ref, int]:
    if not warehouse or not Path(warehouse).exists():
        return {}
    import duckdb

    counts = {}
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        for ref in refs:
            with suppress(duckdb.Error):  # a model dbt built as a view, say
                query = f'SELECT count(*) FROM "{ref[1]}"."{ref[2]}"'
                counts[ref] = con.execute(query).fetchone()[0]
    finally:
        con.close()
    return counts


def dbt_steps(run_results: dict, manifest: dict, warehouse: str | Path | None = None) -> list[Step]:
    """One step per model and seed dbt built (tests go to the data quality table)."""
    picked = []
    for result in run_results.get("results", []):
        uid = result["unique_id"]
        if not uid.startswith(("model.", "seed.")):
            continue
        node = manifest["nodes"][uid]
        name = node.get("alias") or node["name"]
        target = (node["schema"], node["schema"], name)
        picked.append((result, node, target))
    counts = _row_counts(warehouse, [t for r, _, t in picked if r["status"] == "success"])

    steps = []
    for result, node, target in picked:
        timing = {t["name"]: t for t in result.get("timing", [])}
        window = timing.get("execute") or timing.get("compile") or {}
        status = _STATUS.get(result["status"], "skipped")
        steps.append(Step(
            "dbt", target, _dbt_inputs(node, manifest), status,
            started_at=_utc(window.get("started_at")), ended_at=_utc(window.get("completed_at")),
            rows_out=counts.get(target),
            error=result.get("message") if status == "failed" else None,
        ))  # fmt: skip
    return steps


def record_dbt(lake: ObjectStore, run_results_path: str | Path, manifest_path: str | Path,
               warehouse: str | Path | None, exit_code: int,
               ctx: Context | None = None) -> str | None:  # fmt: skip
    recorder = Recorder(lake, "dbt", ctx)
    run_results, manifest = Path(run_results_path), Path(manifest_path)
    if run_results.exists() and manifest.exists():
        results, nodes = json.loads(run_results.read_text()), json.loads(manifest.read_text())
        for step in dbt_steps(results, nodes, warehouse):
            recorder.add(step)
        try:  # the tests go to the data quality table
            write_checks(lake, "dbt", dbt_checks(results, nodes), recorder.ctx)
        except Exception as error:  # monitoring must never break the data
            print(f"warning: could not record dbt tests: {error}", file=sys.stderr)
    if exit_code and not any(s.status == "failed" for s in recorder.steps):
        why = f"dbt build exited with code {exit_code}"
        if not run_results.exists():
            why += " before writing run results"
        recorder.add(Step("dbt", WILDCARD, [], "failed", recorder.started_at, _now(), error=why))
    return recorder.flush()


# --- executions: the roll-up ------------------------------------------------------------


def _recent_days(days: int) -> list[str]:
    today = datetime.now(UTC).date()
    return [(today - timedelta(days=n)).isoformat() for n in range(days)]


def step_keys(lake: ObjectStore, days: int = 2, execution_id: str | None = None) -> list[str]:
    keys = []
    for day in _recent_days(days):
        for key in lake.list(f"{STEPS}/run_date={day}/"):
            name = key.rsplit("/", 1)[1]
            if not key.endswith(".parquet"):
                continue
            if execution_id and not name.startswith(f"{safe_id(execution_id)}__"):
                continue
            keys.append(key)
    return keys


def execution_of(key: str) -> str:
    """The (file-safe) execution id a step or execution file belongs to."""
    return key.rsplit("/", 1)[1].split("__", 1)[0].removesuffix(".parquet")


def to_summarize(lake: ObjectStore, days: int, execution_id: str | None = None,
                 current: str | None = None, everything: bool = False) -> list[str]:  # fmt: skip
    """Step files of the executions that need a (new) summary.

    One execution if given; otherwise every recent one without a summary yet,
    plus the current one (its later steps change its summary).
    """
    keys = step_keys(lake, days, execution_id)
    if execution_id or everything:
        return keys
    done = {execution_of(k) for k in lake.list(f"{EXECUTIONS}/") if k.endswith(".parquet")}
    wanted = {execution_of(k) for k in keys} - done
    if current:
        wanted.add(safe_id(current))
    return [k for k in keys if execution_of(k) in wanted]


def read_steps(lake: ObjectStore, keys: list[str]) -> pl.DataFrame:
    with ThreadPoolExecutor(max_workers=16) as pool:  # small files: round-trip bound
        frames = [pl.read_parquet(io.BytesIO(body)) for body in pool.map(lake.get, keys)]
    if not frames:
        return steps_frame([])
    steps = pl.concat(frames, how="diagonal_relaxed")
    if "project" not in steps.columns:
        steps = steps.with_columns(project=pl.lit(None, pl.String))
    # steps recorded before the project column existed are all this project's
    return steps.with_columns(pl.col("project").fill_null(PROJECT))


def summarize(steps: pl.DataFrame) -> pl.DataFrame:
    """One row per execution, layer, schema and table: the monitor's baseline."""
    if steps.is_empty():
        return pl.DataFrame(schema=EXECUTION_SCHEMA)
    # a retried task counts its last attempt only
    last = steps.group_by("execution_id", "task").agg(pl.col("attempt").max().alias("_last"))
    final = steps.join(last, on=["execution_id", "task"]).filter(
        pl.col("attempt") == pl.col("_last")
    )
    keys = ["execution_id", "layer", "schema_name", "table_name"]
    inputs = (
        pl.col("inputs").drop_nulls().str.split(", ")
        .list.explode(keep_nulls=False, empty_as_null=False)
        .unique(maintain_order=True).str.join(", ")
    )  # fmt: skip
    out = final.sort("started_at").group_by(keys, maintain_order=True).agg(
        pl.col("project").first(),
        pl.col("orchestrator").first(),
        pl.col("pipeline").first(),
        pl.col("task").unique(maintain_order=True).str.join(", ").alias("tasks"),
        inputs.alias("inputs"),
        pl.col("started_at").min(),
        pl.col("ended_at").max(),
        pl.len().cast(pl.Int64).alias("steps"),
        (pl.col("status") == "success").sum().cast(pl.Int64).alias("steps_succeeded"),
        (pl.col("status") == "failed").sum().cast(pl.Int64).alias("steps_failed"),
        (pl.col("status") == "skipped").sum().cast(pl.Int64).alias("steps_skipped"),
        pl.col("attempt").max().cast(pl.Int64).alias("attempts"),
        pl.col("rows_in").sum(),
        pl.col("rows_out").sum(),
        pl.col("rows_rejected").sum(),
        pl.col("bytes_out").sum(),
        pl.col("error").drop_nulls().first().alias("first_error"),
    )  # fmt: skip
    status = (
        pl.when(pl.col("steps_failed") > 0).then(pl.lit("failed"))
        .when(pl.col("steps_skipped") == pl.col("steps")).then(pl.lit("skipped"))
        .otherwise(pl.lit("success"))
    )  # fmt: skip
    out = out.with_columns(
        status.alias("status"),
        ((pl.col("ended_at") - pl.col("started_at")).dt.total_microseconds() / 1e6).alias(
            "duration_seconds"
        ),
        pl.lit(_now()).cast(pl.Datetime("us")).alias("summarized_at"),
        pl.col("inputs").replace("", None),
    )
    return out.select([pl.col(c).cast(t) for c, t in EXECUTION_SCHEMA.items()]).sort(
        "execution_id", "layer", "table_name"
    )


def write_executions(lake: ObjectStore, executions: pl.DataFrame) -> list[str]:
    """One file per execution, in the partition of the day it started; rewriting replaces it."""
    keys = []
    for (execution_id,), frame in executions.group_by("execution_id", maintain_order=True):
        started: date = frame["started_at"].min().date()
        key = f"{EXECUTIONS}/run_date={started.isoformat()}/{safe_id(execution_id)}.parquet"
        for other in lake.list(f"{EXECUTIONS}/"):  # an execution re-dated across midnight
            if other.endswith(f"/{safe_id(execution_id)}.parquet") and other != key:
                lake.delete(other)
        buffer = io.BytesIO()
        frame.write_parquet(buffer, compression="zstd")
        lake.put(key, buffer.getvalue())
        keys.append(key)
    return keys


# --- the catalog ------------------------------------------------------------------------

# Every monitoring table: Glue name, folder in the lake, columns (run_date partitions each)
OPS_TABLES: tuple[tuple[str, str, dict[str, pl.DataType]], ...] = (
    (f"{PROJECT}_step_details", STEPS, STEP_SCHEMA),
    (f"{PROJECT}_executions", EXECUTIONS, EXECUTION_SCHEMA),
    (f"{PROJECT}_test_results", CHECKS, CHECK_SCHEMA),
    (f"{PROJECT}_costs", COSTS, COST_SCHEMA),
)


def ops_tables(store: ObjectStore) -> list:
    from retail.catalog import LandingTable, glue_type

    tables = []
    for name, prefix, schema in OPS_TABLES:
        days = sorted({k.split("/")[2].removeprefix("run_date=")
                       for k in store.list(f"{prefix}/") if k.endswith(".parquet")})  # fmt: skip
        if days:
            columns = [(c, glue_type(t)) for c, t in schema.items()]
            tables.append(LandingTable(name, prefix, ("run_date",), "parquet", columns,
                                       [(d,) for d in days]))  # fmt: skip
    return tables


def retire_legacy_tables(glue, database: str = LAKE_SCHEMA) -> list[str]:
    """Drop the first home of these tables (ops_* in the lake's database), if still there."""
    dropped = []
    for name in LEGACY_TABLES:
        try:
            glue.delete_table(DatabaseName=database, Name=name)
            dropped.append(name)
        except glue.exceptions.EntityNotFoundException:
            pass
    return dropped


# --- command line -----------------------------------------------------------------------


def _report(executions: pl.DataFrame) -> None:
    for (execution_id,), frame in executions.group_by("execution_id", maintain_order=True):
        failed = frame.filter(pl.col("status") == "failed")
        state = "FAILED" if failed.height else "ok"
        print(f"{execution_id}: {frame.height} table(s), {failed.height} failed  [{state}]")
        for row in failed.iter_rows(named=True):
            print(f"  failed: {row['layer']}.{row['schema_name']}.{row['table_name']} "
                  f"({row['tasks']}): {row['first_error']}")  # fmt: skip


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)

    dbt = commands.add_parser("record-dbt", help="record the models and seeds dbt built")
    dbt.add_argument("--lake", required=True)
    dbt.add_argument("--run-results", required=True)
    dbt.add_argument("--manifest", required=True)
    dbt.add_argument("--warehouse")
    dbt.add_argument("--exit-code", type=int, default=0, help="dbt's exit code")

    summary = commands.add_parser("summarize", help="roll steps up into executions")
    summary.add_argument("--lake", required=True)
    summary.add_argument("--execution-id",
                         help="default: the current one (RETAIL_EXECUTION_ID) and any recent "
                              "execution without a summary yet")  # fmt: skip
    summary.add_argument("--all", action="store_true",
                         help="re-summarize every execution of the last --days")  # fmt: skip
    summary.add_argument("--days", type=int, default=2)
    summary.add_argument(
        "--ops-database", help=f"Glue database for the tables, e.g. {OPS_DATABASE}"
    )
    summary.add_argument("--fail-on-failure", action="store_true",
                         help="exit 1 if a summarized execution has a failed table")  # fmt: skip
    args = parser.parse_args(argv)

    lake = open_store(args.lake)
    if args.command == "record-dbt":
        key = record_dbt(lake, args.run_results, args.manifest, args.warehouse, args.exit_code)
        print(f"recorded dbt steps: {key}" if key else "no dbt steps to record")
        return

    keys = to_summarize(lake, args.days, args.execution_id,
                        os.environ.get("RETAIL_EXECUTION_ID"), args.all)  # fmt: skip
    executions = summarize(read_steps(lake, keys))
    write_executions(lake, executions)
    if executions.is_empty():
        print("nothing new to summarize")
    else:
        _report(executions)
    if args.ops_database:
        import boto3

        from retail import catalog

        glue = boto3.client("glue")
        catalog.register(lake, glue, args.ops_database, ops_tables(lake))
        for name in retire_legacy_tables(glue):
            print(f"dropped {LAKE_SCHEMA}.{name}: these tables live in {args.ops_database} now")
    if args.fail_on_failure and (executions["status"] == "failed").any():
        raise SystemExit(1)


if __name__ == "__main__":
    main()
