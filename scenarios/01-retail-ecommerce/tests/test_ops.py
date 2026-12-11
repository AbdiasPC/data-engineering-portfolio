"""The data operations monitor: steps recorded per hop, rolled up per execution and table."""

import io
from datetime import datetime, timedelta

import boto3
import polars as pl
import pytest
from moto import mock_aws
from test_compact import raw  # noqa: F401 (fixture)

from retail import compact as compact_cli
from retail import ops
from retail.lake import LocalStore, open_store

CTX = ops.Context("exec-1", "make", "retail", 1)
T0 = datetime(2026, 12, 9, 10, 0, 0)


@pytest.fixture
def lake(tmp_path):
    return LocalStore(tmp_path / "lake")


def steps_of(lake, execution_id=None) -> pl.DataFrame:
    return ops.read_steps(lake, ops.step_keys(lake, execution_id=execution_id))


def step(task, table, status="success", layer="raw", attempt=1, execution="exec-1", **kw):
    ctx = ops.Context(execution, "airflow", "retail_daily", attempt)
    return ops.Step(task, (layer, "retail_lake", table), [("source", "shop", table[4:])], status,
                    T0, T0 + timedelta(seconds=5), **kw).row(ctx, T0)  # fmt: skip


# --- context ----------------------------------------------------------------------------


def test_airflow_runs_are_executions_and_retries_are_attempts():
    ctx = ops.Context.from_env({
        "AIRFLOW_CTX_DAG_RUN_ID": "scheduled__2026-12-09T05:00:00+00:00",
        "AIRFLOW_CTX_DAG_ID": "retail_daily", "AIRFLOW_CTX_TRY_NUMBER": "2",
    })  # fmt: skip
    assert (ctx.execution_id, ctx.orchestrator, ctx.pipeline, ctx.attempt) == (
        "scheduled__2026-12-09T05:00:00+00:00", "airflow", "retail_daily", 2)  # fmt: skip
    assert ctx.file_id == "scheduled__2026-12-09T05_00_00_00_00"


def test_make_sets_the_execution_and_a_bare_run_gets_its_own():
    ctx = ops.Context.from_env({"RETAIL_EXECUTION_ID": "make-1", "RETAIL_ORCHESTRATOR": "make"})
    assert (ctx.execution_id, ctx.orchestrator, ctx.attempt) == ("make-1", "make", 1)
    a, b = ops.Context.from_env({}), ops.Context.from_env({})
    assert a.execution_id.startswith("manual-") and a.execution_id != b.execution_id


# --- recording --------------------------------------------------------------------------


def test_a_failure_is_recorded_with_the_table_it_was_working_on(lake):
    recorder = ops.Recorder(lake, "extract", CTX)
    with pytest.raises(RuntimeError), recorder.recording():
        recorder.add(ops.Step("extract", *ops.extract_target("customers"), "success", T0, T0))
        error = RuntimeError("connection reset")
        ops.tag(error, *ops.extract_target("orders"))
        raise error
    steps = steps_of(lake)
    assert steps.select("table_name", "status").rows() == [
        ("raw_customers", "success"), ("raw_orders", "failed")]  # fmt: skip
    failed = steps.row(1, named=True)
    assert failed["error"] == "RuntimeError: connection reset"
    assert (failed["source_layer"], failed["source_schema"], failed["source_table"]) == (
        "source", "shop", "orders")  # fmt: skip


def test_an_untagged_failure_is_recorded_for_the_whole_task(lake):
    recorder = ops.Recorder(lake, "publish", CTX)
    with pytest.raises(ValueError), recorder.recording():
        raise ValueError("no warehouse")
    assert steps_of(lake).select("layer", "schema_name", "table_name", "status").row(0) == (
        "*", "*", "*", "failed")  # fmt: skip


def test_recording_never_breaks_the_data(lake, capsys):
    class Broken:
        def put(self, key, data):
            raise OSError("bucket unreachable")

    recorder = ops.Recorder(Broken(), "extract", CTX)
    with recorder.recording():
        recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success"))
    assert "could not record extract steps" in capsys.readouterr().err


def test_steps_are_partitioned_by_day_and_named_after_their_execution(lake):
    recorder = ops.Recorder(
        lake, "extract", ops.Context("scheduled__2026-12-09T05:00", "a", "p", 3)
    )
    recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success"))
    key = recorder.flush()
    assert key.startswith("ops/step_details/run_date=")
    assert key.split("/")[-1].startswith("scheduled__2026-12-09T05_00__extract__a3__")
    assert recorder.flush() is None  # nothing new: no empty files


# --- the hops ---------------------------------------------------------------------------


def test_compaction_records_each_day_it_rewrote_and_a_skip_when_nothing_changed(
    raw,  # noqa: F811
    tmp_path,
    monkeypatch,
):
    monkeypatch.setenv("RETAIL_EXECUTION_ID", "first")
    url = f"file://{tmp_path / 'lake'}"
    compact_cli.main(["--raw", f"file://{raw.root}", "--lake", url])
    lake = open_store(url)
    first = steps_of(lake, "first")
    assert set(first["status"]) == {"success"} and first.height == len(compact_cli._days(raw))
    row = first.row(0, named=True)
    assert (row["layer"], row["schema_name"], row["table_name"]) == ("bronze", "retail_lake",
                                                           "bronze_clickstream")  # fmt: skip
    assert row["source_table"] == "raw_clickstream" and row["partition"].startswith("dt=")
    assert row["rows_in"] == row["rows_out"] + row["rows_rejected"]

    monkeypatch.setenv("RETAIL_EXECUTION_ID", "second")
    compact_cli.main(["--raw", f"file://{raw.root}", "--lake", url])
    assert steps_of(lake, "second").select("status", "rows_out").rows() == [("skipped", 0)]


def test_dbt_records_models_and_seeds_with_their_inputs_but_not_tests():
    manifest = {"nodes": {
        "model.retail.silver_orders": {"name": "silver_orders", "schema": "silver",
            "raw_code": "select * from {{ bronze_rds('orders') }}", "depends_on": {"nodes": []}},
        "model.retail.fact_order_items": {"name": "fact_order_items", "schema": "gold",
            "raw_code": "...", "depends_on": {"nodes": ["model.retail.silver_orders",
                                                        "seed.retail.state_region"]}},
        "seed.retail.state_region": {"name": "state_region", "schema": "reference",
                                     "depends_on": {"nodes": []}},
        "model.retail.silver_sessions": {"name": "silver_sessions", "schema": "silver",
            "raw_code": "from {{ bronze_clickstream() }}", "depends_on": {"nodes": []}},
    }, "sources": {}}  # fmt: skip
    timing = [{"name": "execute", "started_at": "2026-12-09T10:00:00.000000Z",
               "completed_at": "2026-12-09T10:00:02.500000Z"}]  # fmt: skip
    results = {"results": [
        {"unique_id": "model.retail.silver_orders", "status": "success", "timing": timing},
        {"unique_id": "seed.retail.state_region", "status": "success", "timing": timing},
        {"unique_id": "model.retail.fact_order_items", "status": "error", "timing": timing,
         "message": "Binder Error: column x not found"},
        {"unique_id": "model.retail.silver_sessions", "status": "skipped", "timing": []},
        {"unique_id": "test.retail.unique_silver_orders_order_id", "status": "pass"},
    ]}  # fmt: skip
    steps = {s.target[2]: s for s in ops.dbt_steps(results, manifest)}
    assert set(steps) == {"silver_orders", "state_region", "fact_order_items", "silver_sessions"}
    assert steps["silver_orders"].inputs == [("bronze", "retail_lake", "bronze_orders")]
    assert steps["silver_orders"].target == ("silver", "silver", "silver_orders")
    assert steps["silver_sessions"].inputs == [("bronze", "retail_lake", "bronze_clickstream")]
    assert steps["fact_order_items"].inputs == [
        ("silver", "silver", "silver_orders"),
        ("reference", "reference", "state_region"),
    ]
    assert steps["fact_order_items"].status == "failed"
    assert "Binder Error" in steps["fact_order_items"].error
    assert steps["silver_sessions"].status == "skipped"
    row = steps["silver_orders"].row(CTX, T0)
    assert row["duration_seconds"] == 2.5
    assert row["inputs"] == "retail_lake.bronze_orders"


DBT_MANIFEST = {"nodes": {
    "model.retail.silver_orders": {"name": "silver_orders", "schema": "silver"},
    "test.retail.not_null_silver_orders_order_id": {
        "name": "not_null_silver_orders_order_id", "column_name": "order_id",
        "attached_node": "model.retail.silver_orders", "config": {"severity": "ERROR"},
        "test_metadata": {"name": "not_null", "kwargs": {"column_name": "order_id"}}},
    "test.retail.assert_order_milestones_in_order": {
        "name": "assert_order_milestones_in_order", "config": {"severity": "warn"},
        "depends_on": {"nodes": ["model.retail.silver_orders"]}},
}, "sources": {}}  # fmt: skip
DBT_RESULTS = {"results": [
    {"unique_id": "model.retail.silver_orders", "status": "success", "timing": []},
    {"unique_id": "test.retail.not_null_silver_orders_order_id", "status": "pass",
     "failures": 0, "timing": []},
    {"unique_id": "test.retail.assert_order_milestones_in_order", "status": "warn",
     "failures": 189, "message": "Got 189 results, configured to warn if != 0", "timing": []},
]}  # fmt: skip


def test_every_dbt_test_becomes_a_data_quality_check():
    checks = {c.name: c for c in ops.dbt_checks(DBT_RESULTS, DBT_MANIFEST)}
    assert set(checks) == {"not_null_silver_orders_order_id", "assert_order_milestones_in_order"}
    generic = checks["not_null_silver_orders_order_id"]
    assert (generic.test_type, generic.column, generic.severity) == (
        "not_null",
        "order_id",
        "error",
    )
    assert generic.target == ("silver", "silver", "silver_orders") and generic.status == "pass"
    singular = checks["assert_order_milestones_in_order"]
    assert (singular.test_type, singular.severity, singular.status) == ("singular", "warn", "warn")
    assert singular.target == ("silver", "silver", "silver_orders")  # from what it reads
    assert singular.failures == 189 and "configured to warn" in singular.message
    assert not singular.failed  # a warning never fails the run


def test_record_dbt_writes_its_tests_next_to_its_steps(lake, tmp_path):
    import json

    (tmp_path / "run_results.json").write_text(json.dumps(DBT_RESULTS))
    (tmp_path / "manifest.json").write_text(json.dumps(DBT_MANIFEST))
    ops.record_dbt(lake, tmp_path / "run_results.json", tmp_path / "manifest.json", None, 0, CTX)
    assert set(steps_of(lake)["table_name"]) == {"silver_orders"}  # tests aren't steps
    (key,) = lake.list(ops.CHECKS)
    assert key.split("/")[-1].startswith("exec-1__dbt__a1__")
    checks = pl.read_parquet(io.BytesIO(lake.get(key)))
    assert checks.schema == pl.Schema(ops.CHECK_SCHEMA)
    assert sorted(checks["status"]) == ["pass", "warn"]
    assert set(checks["execution_id"]) == {"exec-1"}


def test_dbt_failing_before_its_run_results_is_still_a_failure(lake, tmp_path):
    ops.record_dbt(lake, tmp_path / "missing.json", tmp_path / "manifest.json", None, 2, CTX)
    row = steps_of(lake).row(0, named=True)
    assert (row["task"], row["table_name"], row["status"]) == ("dbt", "*", "failed")
    assert row["error"] == "dbt build exited with code 2 before writing run results"


# --- executions -------------------------------------------------------------------------


def test_executions_roll_steps_up_per_table_and_layer():
    steps = ops.steps_frame([
        step("extract", "raw_orders", rows_in=10, rows_out=10, bytes_out=100),
        step("extract", "raw_orders", rows_in=5, rows_out=5, bytes_out=50),
        step("extract", "raw_sellers", "skipped", rows_in=0, rows_out=0),
        step("extract", "raw_payments", "failed", error="boom"),
        step("load_bronze", "bronze_orders", layer="bronze", rows_out=15),
    ])  # fmt: skip
    out = {r["table_name"]: r for r in ops.summarize(steps).iter_rows(named=True)}
    assert out["raw_orders"]["status"] == "success"
    assert (out["raw_orders"]["steps"], out["raw_orders"]["rows_out"]) == (2, 15)
    assert out["raw_orders"]["bytes_out"] == 150 and out["raw_orders"]["inputs"] == "shop.orders"
    assert out["raw_sellers"]["status"] == "skipped"
    assert (out["raw_payments"]["status"], out["raw_payments"]["first_error"]) == ("failed", "boom")
    assert (out["bronze_orders"]["layer"], out["bronze_orders"]["schema_name"]) == (
        "bronze", "retail_lake")  # fmt: skip
    assert out["raw_orders"]["duration_seconds"] == 5.0


def test_a_task_airflow_retried_counts_its_last_attempt():
    steps = ops.steps_frame([
        step("extract", "raw_orders", "failed", attempt=1, error="timeout"),
        step("extract", "raw_orders", attempt=2, rows_out=3),
        step("extract", "raw_customers", attempt=2, rows_out=1),
    ])  # fmt: skip
    out = {r["table_name"]: r for r in ops.summarize(steps).iter_rows(named=True)}
    assert out["raw_orders"]["status"] == "success" and out["raw_orders"]["attempts"] == 2
    assert out["raw_orders"]["first_error"] is None


def test_executions_are_rewritten_not_duplicated(lake):
    recorder = ops.Recorder(lake, "extract", CTX)
    recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success", rows_out=1))
    recorder.flush()
    for _ in range(2):
        ops.write_executions(lake, ops.summarize(steps_of(lake)))
    keys = [k for k in lake.list(ops.EXECUTIONS + "/") if k.endswith(".parquet")]
    assert len(keys) == 1 and keys[0].endswith("/exec-1.parquet")
    written = pl.read_parquet(io.BytesIO(lake.get(keys[0])))
    assert written.schema == pl.Schema(ops.EXECUTION_SCHEMA)


def test_summarize_reports_failures_and_can_fail_the_run(lake, tmp_path, capsys):
    recorder = ops.Recorder(lake, "extract", CTX)
    recorder.add(ops.Step("extract", *ops.extract_target("orders"), "failed", error="boom"))
    recorder.flush()
    url = f"file://{tmp_path / 'lake'}"
    ops.main(["summarize", "--lake", url])  # reports, doesn't fail
    assert "exec-1: 1 table(s), 1 failed  [FAILED]" in capsys.readouterr().out
    with pytest.raises(SystemExit) as exit_:
        ops.main(["summarize", "--lake", url, "--execution-id", "exec-1", "--fail-on-failure"])
    assert exit_.value.code == 1
    assert "failed: raw.retail_lake.raw_orders (extract): boom" in capsys.readouterr().out


def test_ops_tables_are_cataloged_with_one_partition_per_day():
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="lake")
        glue = boto3.client("glue", region_name="us-east-1")
        glue.create_database(DatabaseInput={"Name": "data_ops"})
        lake = open_store("s3://lake")
        recorder = ops.Recorder(lake, "extract", CTX)
        recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success", rows_out=1))
        recorder.flush()
        ops.write_executions(lake, ops.summarize(steps_of(lake)))
        check = ops.Check("freshness", "freshness_bi_orders", ("gold", "gold", "bi_orders"), "pass")
        ops.write_checks(lake, "quality", [check], CTX)

        from retail import catalog

        catalog.register(lake, glue, "data_ops", ops.ops_tables(lake))
        names = {t["Name"] for t in glue.get_tables(DatabaseName="data_ops")["TableList"]}
        assert names == {"retail_step_details", "retail_executions", "retail_test_results"}
        for name in ("retail_step_details", "retail_executions", "retail_test_results"):
            table = glue.get_table(DatabaseName="data_ops", Name=name)["Table"]
            assert [k["Name"] for k in table["PartitionKeys"]] == ["run_date"]
            parts = glue.get_partitions(DatabaseName="data_ops", TableName=name)["Partitions"]
            assert len(parts) == 1
        spec = glue.get_table(DatabaseName="data_ops", Name="retail_executions")["Table"]
        columns = {c["Name"]: c["Type"] for c in spec["StorageDescriptor"]["Columns"]}
        assert columns["started_at"] == "timestamp" and columns["rows_out"] == "bigint"
        assert {"project", "layer", "schema_name", "table_name", "status"} <= set(columns)
        assert "Data operations monitor" in spec["Description"]


def test_the_first_home_of_the_tables_is_cleaned_up():
    with mock_aws():
        glue = boto3.client("glue", region_name="us-east-1")
        glue.create_database(DatabaseInput={"Name": "retail_lake"})
        glue.create_table(DatabaseName="retail_lake", TableInput={"Name": "ops_executions"})
        glue.create_table(DatabaseName="retail_lake", TableInput={"Name": "silver_orders"})
        assert ops.retire_legacy_tables(glue) == ["ops_executions"]
        assert ops.retire_legacy_tables(glue) == []  # nothing left: a no-op
        names = [t["Name"] for t in glue.get_tables(DatabaseName="retail_lake")["TableList"]]
        assert names == ["silver_orders"]


def test_every_row_names_its_project():
    row = step("extract", "raw_orders")
    assert row["project"] == "retail"
    out = ops.summarize(ops.steps_frame([row]))
    assert out["project"].to_list() == ["retail"]


def test_steps_recorded_before_the_project_column_still_name_their_project(lake):
    """Step files written before ``project`` existed lack the column; their
    executions are summarized as this project's, not with an empty project."""
    for execution in ("before", "after"):
        recorder = ops.Recorder(lake, "extract", ops.Context(execution, "make", "retail", 1))
        recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success", rows_out=1))
        recorder.flush()
    (old,) = ops.step_keys(lake, execution_id="before")
    lake.put(old, _parquet(pl.read_parquet(io.BytesIO(lake.get(old))).drop("project")))

    assert ops.read_steps(lake, [old])["project"].to_list() == ["retail"]
    out = ops.summarize(steps_of(lake))
    assert out.sort("execution_id")["project"].to_list() == ["retail", "retail"]


def _parquet(df: pl.DataFrame) -> bytes:
    buffer = io.BytesIO()
    df.write_parquet(buffer)
    return buffer.getvalue()


def test_the_step_schema_round_trips_through_parquet(lake):
    recorder = ops.Recorder(lake, "extract", CTX)
    recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success"))
    key = recorder.flush()
    assert pl.read_parquet(io.BytesIO(lake.get(key))).schema == pl.Schema(ops.STEP_SCHEMA)


def test_summarize_picks_the_current_execution_and_any_left_unsummarized(lake):
    for execution in ("old-done", "old-missed", "current"):
        recorder = ops.Recorder(lake, "extract", ops.Context(execution, "make", "retail", 1))
        recorder.add(ops.Step("extract", *ops.extract_target("orders"), "success", rows_out=1))
        recorder.flush()
    ops.write_executions(lake, ops.summarize(steps_of(lake, "old-done")))
    picked = {ops.execution_of(k) for k in ops.to_summarize(lake, 2, current="current")}
    assert picked == {"old-missed", "current"}
    assert {ops.execution_of(k) for k in ops.to_summarize(lake, 2, "old-done")} == {"old-done"}
    assert len(ops.to_summarize(lake, 2, everything=True)) == 3
