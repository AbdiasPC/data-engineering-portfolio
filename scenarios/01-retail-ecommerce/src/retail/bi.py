"""BI layer: a read-only snapshot of gold, and Superset dashboards as code.

Two jobs:

* ``snapshot`` copies the gold tables into their own DuckDB file. The BI tool
  reads that copy, so it never holds a lock on the warehouse that Airflow
  rebuilds every hour, and dashboards don't change mid-session. The monitoring
  tables (``data_ops``) go into it too, from a folder lake, so the data
  operations dashboard works off AWS as well.
* ``bundle`` turns ``bi/measures.yml`` and ``bi/dashboards.yml`` into a
  Superset import bundle (database, datasets with their metrics, charts and
  dashboards). The same two files are the blueprint for QuickSight.

UUIDs are derived from names, so importing again updates the same objects
instead of creating copies.
"""

import argparse
import io
import os
import time
import uuid
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import yaml

NAMESPACE = uuid.UUID("6f1f7a4e-3c2b-4d8e-9a5f-0b7c1d2e3f40")
VERSION = "1.0.0"
SCHEMA = "gold"
PROJECT = "retail"  # the domain these dashboards are about
# Datasets with `schema: ops` read the monitoring tables (dataplat.ops), which live
# in their own database: data_ops in Glue, and a schema of that name in the snapshot
OPS_SCHEMA = "data_ops"
# The same dashboards can read the local snapshot (DuckDB) or the lake on AWS
# (Athena): only the database connection and the schema change. Both keep the
# same uuid, so switching re-points the existing charts instead of copying them.
DATABASE_NAMES = {"duckdb": "Retail gold (DuckDB)", "awsathena": "Retail gold (Athena)"}
BUNDLE_ROOT = "retail_bi"
TIME_TYPES = ("DATE", "TIMESTAMP")


class SpecError(ValueError):
    """The dashboard spec refers to something that doesn't exist."""


def stable_uuid(kind: str, key: str) -> str:
    return str(uuid.uuid5(NAMESPACE, f"retail-bi/{kind}/{key}"))


# --- Snapshot -------------------------------------------------------------------------


def snapshot(
    warehouse: Path, out: Path, timeout: float = 120.0, lake: str | None = None
) -> dict[str, int]:
    """Copy every gold table from ``warehouse`` into ``out``; return row counts.

    The copy is written next to ``out`` and renamed into place, so a BI tool
    reading ``out`` sees either the old snapshot or the new one, never half of
    one. While dbt holds the warehouse (a build is running), wait and retry.
    """
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    counts: dict[str, int] = {}
    target = duckdb.connect(str(tmp))
    try:
        deadline = time.monotonic() + timeout
        while True:
            try:
                target.execute("ATTACH ? AS warehouse (READ_ONLY)", [str(warehouse)])
                break
            except duckdb.IOException:
                if time.monotonic() > deadline:
                    raise
                time.sleep(2)  # dbt is writing: wait for the build to finish
        tables = [
            row[0]
            for row in target.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_catalog = "
                "'warehouse' AND table_schema = ? AND table_type = 'BASE TABLE' "
                "ORDER BY table_name",
                [SCHEMA],
            ).fetchall()
        ]
        if not tables:
            raise SpecError(f"no {SCHEMA} tables in {warehouse}: run make transform first")
        target.execute(f"CREATE SCHEMA {SCHEMA}")
        for table in tables:
            target.execute(
                f'CREATE TABLE {SCHEMA}."{table}" AS SELECT * FROM warehouse.{SCHEMA}."{table}"'
            )
            counts[table] = target.execute(f'SELECT count(*) FROM {SCHEMA}."{table}"').fetchone()[0]
        target.execute("DETACH warehouse")
        counts |= copy_ops_tables(target, lake)
    finally:
        target.close()
    os.replace(tmp, out)
    return counts


def _sql_type(dtype) -> str:
    from dataplat.catalog import glue_type

    kind = glue_type(dtype)
    return {"string": "VARCHAR", "timestamp": "TIMESTAMP"}.get(kind, kind.upper())


def ops_columns(table: str) -> list[tuple[str, str]]:
    """The columns of a monitoring table as SQL types, its run_date partition last."""
    from dataplat import ops

    try:
        schema = ops.table_schema(table)
    except KeyError as error:
        raise SpecError(str(error.args[0])) from None
    return [(c, _sql_type(t)) for c, t in schema.items()] + [("run_date", "VARCHAR")]


def ops_tables() -> list:
    """The monitoring tables the dashboards read: retail's, and the platform's costs."""
    from dataplat import ops

    return ops.domain_tables(PROJECT) + list(ops.PLATFORM_TABLES)


def copy_ops_tables(con: duckdb.DuckDBPyConnection, lake: str | None) -> dict[str, int]:
    """Create every monitoring table in OPS_SCHEMA, filled from a folder lake if given."""
    root = Path(lake.removeprefix("file://")) if lake and lake.startswith("file://") else None
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {OPS_SCHEMA}")
    counts = {}
    for name, prefix, _ in ops_tables():
        columns = ", ".join(f'"{c}" {t}' for c, t in ops_columns(name))
        con.execute(f"CREATE OR REPLACE TABLE {OPS_SCHEMA}.{name} ({columns})")
        files = sorted(str(f) for f in (root / prefix).glob("run_date=*/*.parquet")) if root else []
        if files:
            con.execute(
                f"INSERT INTO {OPS_SCHEMA}.{name} BY NAME SELECT * FROM read_parquet(?, "
                "union_by_name = true, hive_partitioning = true, hive_types_autocast = false)",
                [files],
            )
        counts[f"{OPS_SCHEMA}.{name}"] = con.execute(
            f"SELECT count(*) FROM {OPS_SCHEMA}.{name}"
        ).fetchone()[0]
    return counts


# --- Spec -----------------------------------------------------------------------------


@dataclass(frozen=True)
class Spec:
    datasets: dict[str, dict[str, Any]]
    measures: dict[str, dict[str, Any]]
    charts: dict[str, dict[str, Any]]
    dashboards: list[dict[str, Any]]


def load_spec(bi_dir: Path) -> Spec:
    measures_file = yaml.safe_load((bi_dir / "measures.yml").read_text())
    dashboards_file = yaml.safe_load((bi_dir / "dashboards.yml").read_text())
    spec = Spec(
        datasets=measures_file["datasets"],
        measures={m["name"]: m for m in measures_file["measures"]},
        charts=dashboards_file["charts"],
        dashboards=dashboards_file["dashboards"],
    )
    validate(spec)
    return spec


def chart_metrics(chart: dict[str, Any]) -> list[str]:
    return [chart["metric"]] if chart["type"] == "kpi" else list(chart["metrics"])


def validate(spec: Spec) -> None:
    """Every reference must resolve: no typo reaches Superset (or QuickSight)."""
    problems = []
    for name, dataset in spec.datasets.items():
        if dataset.get("schema", "gold") not in ("gold", "ops"):
            problems.append(f"dataset {name}: schema must be gold or ops")
    for name, measure in spec.measures.items():
        if measure["dataset"] not in spec.datasets:
            problems.append(f"measure {name}: unknown dataset {measure['dataset']}")
        for field in ("label", "definition", "superset", "quicksight", "format"):
            if not measure.get(field):
                problems.append(f"measure {name}: missing {field}")
    for key, chart in spec.charts.items():
        if chart["dataset"] not in spec.datasets:
            problems.append(f"chart {key}: unknown dataset {chart['dataset']}")
        if chart["type"] not in ("kpi", "line", "bar", "table"):
            problems.append(f"chart {key}: unknown type {chart['type']}")
        for metric in chart_metrics(chart):
            measure = spec.measures.get(metric)
            if measure is None:
                problems.append(f"chart {key}: unknown measure {metric}")
            elif measure["dataset"] != chart["dataset"]:
                problems.append(
                    f"chart {key}: measure {metric} belongs to {measure['dataset']}, "
                    f"not {chart['dataset']}"
                )
    used = set()
    for dashboard in spec.dashboards:
        for row in dashboard["rows"]:
            for key in row.get("charts", []):
                used.add(key)
                if key not in spec.charts:
                    problems.append(f"dashboard {dashboard['key']}: unknown chart {key}")
        for flt in dashboard.get("filters", []):
            if flt["type"] == "select" and flt["dataset"] not in spec.datasets:
                problems.append(f"dashboard {dashboard['key']}: unknown dataset {flt['dataset']}")
    for key in sorted(set(spec.charts) - used):
        problems.append(f"chart {key} isn't on any dashboard")
    if problems:
        raise SpecError("; ".join(problems))


# --- Superset bundle ------------------------------------------------------------------


def is_ops(dataset: dict[str, Any]) -> bool:
    return dataset.get("schema") == "ops"


def table_columns(warehouse: Path, tables: list[str]) -> dict[str, list[tuple[str, str]]]:
    with duckdb.connect(str(warehouse), read_only=True) as con:
        return {
            table: con.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
                [SCHEMA, table],
            ).fetchall()
            for table in tables
        }


def engine_of(uri: str) -> str:
    engine = uri.split(":", 1)[0].split("+", 1)[0]
    if engine not in DATABASE_NAMES:
        raise SpecError(f"unsupported database {uri!r}: use duckdb:// or awsathena+rest://")
    return engine


def database_asset(uri: str) -> dict[str, Any]:
    engine = engine_of(uri)
    # The DuckDB snapshot is read-only: open it that way, so several users never lock it
    connect_args = {"read_only": True} if engine == "duckdb" else {}
    return {
        "database_name": DATABASE_NAMES[engine],
        "sqlalchemy_uri": uri,
        "cache_timeout": None,
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
        "allow_csv_upload": False,
        "extra": {"engine_params": {"connect_args": connect_args}},
        "uuid": stable_uuid("database", "retail"),
        "version": VERSION,
    }


def dataset_asset(
    key: str, spec: Spec, columns: list[tuple[str, str]], schema: str = SCHEMA
) -> dict[str, Any]:
    dataset = spec.datasets[key]
    if not columns:
        raise SpecError(f"dataset {key}: table {SCHEMA}.{dataset['table']} not found")
    names = {name for name, _ in columns}
    if dataset["time_column"] not in names:
        raise SpecError(f"dataset {key}: no column {dataset['time_column']}")
    return {
        "table_name": dataset["table"],
        "main_dttm_col": dataset["time_column"],
        "description": dataset["description"],
        "default_endpoint": None,
        "offset": 0,
        "cache_timeout": None,
        "schema": schema,
        "sql": None,
        "params": None,
        "template_params": None,
        "filter_select_enabled": True,
        "fetch_values_predicate": None,
        "extra": None,
        "uuid": stable_uuid("dataset", key),
        "metrics": [
            {
                "metric_name": name,
                "verbose_name": measure["label"],
                "metric_type": None,
                "expression": measure["superset"],
                "description": measure["definition"],
                "d3format": measure["format"],
                "extra": {"quicksight": measure["quicksight"]},
                "warning_text": None,
            }
            for name, measure in spec.measures.items()
            if measure["dataset"] == key
        ],
        "columns": [
            {
                "column_name": name,
                "verbose_name": dataset.get("labels", {}).get(name),
                "is_dttm": data_type.startswith(TIME_TYPES),
                "is_active": True,
                "type": data_type,
                "groupby": True,
                "filterable": True,
                "expression": None,
                "description": None,
                "python_date_format": None,
                "extra": None,
            }
            for name, data_type in columns
        ],
        "version": VERSION,
        "database_uuid": stable_uuid("database", "retail"),
    }


def temporal_filter(column: str) -> dict[str, Any]:
    """Lets a dashboard's date filter reach the chart (Superset's time range)."""
    return {
        "clause": "WHERE",
        "comparator": "No filter",
        "expressionType": "SIMPLE",
        "operator": "TEMPORAL_RANGE",
        "subject": column,
    }


def sql_filter(expression: str, clause: str = "WHERE") -> dict[str, Any]:
    return {"clause": clause, "expressionType": "SQL", "sqlExpression": expression}


def chart_params(key: str, chart: dict[str, Any], spec: Spec) -> dict[str, Any]:
    dataset = spec.datasets[chart["dataset"]]
    metrics = chart_metrics(chart)
    fmt = spec.measures[metrics[0]]["format"]
    params: dict[str, Any] = {
        "viz_type": "",
        "datasource": f"{chart['dataset']}__table",  # remapped on import
        "adhoc_filters": [temporal_filter(dataset["time_column"])]
        + [sql_filter(f) for f in chart.get("filters", [])]
        + [sql_filter(h, "HAVING") for h in chart.get("having", [])],
        "extra_form_data": {},
        "dashboards": [],
    }
    kind = chart["type"]
    if kind == "kpi":
        params |= {
            "viz_type": "big_number_total",
            "metric": metrics[0],
            "subheader": "",
            "header_font_size": 0.4,
            "subheader_font_size": 0.15,
            "y_axis_format": fmt,
        }
    elif kind == "line":
        params |= {
            "viz_type": "echarts_timeseries_line",
            "x_axis": dataset["time_column"],
            "time_grain_sqla": chart.get("time_grain", "P1W"),
            "metrics": metrics,
            "groupby": chart.get("groupby", []),
            "row_limit": 10000,
            "show_legend": True,
            "legendType": "scroll",
            "legendOrientation": "top",
            "rich_tooltip": True,
            "y_axis_format": fmt,
            "y_axis_bounds": [0, chart["y_max"]] if "y_max" in chart else [None, None],
            "x_axis_time_format": "smart_date",
            "truncateXAxis": True,
        }
    elif kind == "bar":
        sort_by_x = chart.get("sort_by_x", False)
        horizontal = chart.get("horizontal", False)
        # Horizontal bars are drawn bottom-up: flip the order so the first item is on top
        ascending = sort_by_x != horizontal
        params |= {
            "viz_type": "echarts_timeseries_bar",
            "x_axis": chart["x"],
            "metrics": metrics,
            "groupby": chart.get("groupby", []),
            "orientation": "horizontal" if horizontal else "vertical",
            "stack": "Stack" if chart.get("stacked") else None,
            "row_limit": chart.get("limit", 1000),
            "x_axis_sort": chart["x"] if sort_by_x else metrics[0],
            "x_axis_sort_asc": ascending,
            "x_axis_sort_series": "name",
            "x_axis_sort_series_ascending": True,
            "show_legend": bool(chart.get("groupby")),
            "legendType": "scroll",
            "legendOrientation": "top",
            "rich_tooltip": True,
            "y_axis_format": fmt,
            "truncateXAxis": True,
        }
    elif kind == "table":
        params |= {
            "viz_type": "table",
            "query_mode": "aggregate",
            "groupby": chart["groupby"],
            "metrics": metrics,
            "all_columns": [],
            "percent_metrics": [],
            "order_desc": True,
            "timeseries_limit_metric": metrics[0],
            "row_limit": chart.get("limit", 100),
            "table_timestamp_format": "smart_date",
            "show_cell_bars": True,
            "column_config": {m: {"d3NumberFormat": spec.measures[m]["format"]} for m in metrics},
        }
    return params


def chart_asset(key: str, chart: dict[str, Any], spec: Spec) -> dict[str, Any]:
    params = chart_params(key, chart, spec)
    return {
        "slice_name": chart["title"],
        "description": None,
        "certified_by": None,
        "certification_details": None,
        "viz_type": params["viz_type"],
        "params": params,
        "query_context": None,
        "cache_timeout": None,
        "uuid": stable_uuid("chart", key),
        "version": VERSION,
        "dataset_uuid": stable_uuid("dataset", chart["dataset"]),
    }


def dashboard_asset(dashboard: dict[str, Any], spec: Spec) -> dict[str, Any]:
    key = dashboard["key"]
    position: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "parents": ["ROOT_ID"], "type": "GRID"},
        "HEADER_ID": {"id": "HEADER_ID", "meta": {"text": dashboard["title"]}, "type": "HEADER"},
    }
    for r, row in enumerate(dashboard["rows"]):
        row_id = f"ROW-{key}-{r}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "children": [],
            "id": row_id,
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
            "parents": ["ROOT_ID", "GRID_ID"],
            "type": "ROW",
        }
        parents = ["ROOT_ID", "GRID_ID", row_id]
        if "markdown" in row:
            md_id = f"MARKDOWN-{key}-{r}"
            position[row_id]["children"].append(md_id)
            position[md_id] = {
                "children": [],
                "id": md_id,
                "meta": {"code": row["markdown"], "height": row.get("height", 12), "width": 12},
                "parents": parents,
                "type": "MARKDOWN",
            }
            continue
        width = 12 // len(row["charts"])
        for c, chart_key in enumerate(row["charts"]):
            chart_id = f"CHART-{key}-{r}-{c}"
            position[row_id]["children"].append(chart_id)
            position[chart_id] = {
                "children": [],
                "id": chart_id,
                "meta": {
                    "chartId": 0,  # remapped on import, from the uuid
                    "height": row.get("height", 50),
                    "sliceName": spec.charts[chart_key]["title"],
                    "uuid": stable_uuid("chart", chart_key),
                    "width": spec.charts[chart_key].get("width", width),
                },
                "parents": parents,
                "type": "CHART",
            }
    filters = []
    for i, flt in enumerate(dashboard.get("filters", [])):
        base = {
            "id": f"NATIVE_FILTER-{key}-{i}",
            "name": flt["name"],
            "description": "",
            "type": "NATIVE_FILTER",
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
        }
        if flt["type"] == "time":
            base |= {"filterType": "filter_time", "targets": [{}], "controlValues": {}}
        else:
            base |= {
                "filterType": "filter_select",
                "targets": [
                    {
                        "datasetUuid": stable_uuid("dataset", flt["dataset"]),
                        "column": {"name": flt["column"]},
                    }
                ],
                "controlValues": {
                    "multiSelect": True,
                    "enableEmptyFilter": False,
                    "defaultToFirstItem": False,
                    "inverseSelection": False,
                    "searchAllOptions": False,
                },
            }
        filters.append(base)
    return {
        "dashboard_title": dashboard["title"],
        "description": None,
        "css": "",
        "slug": f"retail-{key}",
        "uuid": stable_uuid("dashboard", key),
        "position": position,
        "metadata": {
            "native_filter_configuration": filters,
            "color_scheme": "supersetColors",
            "cross_filters_enabled": True,
            "refresh_frequency": 0,
            "timed_refresh_immune_slices": [],
            "expanded_slices": {},
            "label_colors": {},
            "default_filters": "{}",
            "chart_configuration": {},
        },
        "version": VERSION,
        "published": True,
    }


def bundle_files(
    spec: Spec, warehouse: Path, database_uri: str, schema: str = SCHEMA,
    ops_schema: str = OPS_SCHEMA,
) -> dict[str, dict[str, Any]]:  # fmt: skip
    """Every file of the import bundle, by path inside the zip.

    Gold column types come from the snapshot, monitoring ones from dataplat.ops.
    ``schema`` is where the gold tables are in the database Superset opens
    (``gold`` in the snapshot, the Glue database on Athena), ``ops_schema``
    where the monitoring tables are (``data_ops`` in both).
    """
    columns = table_columns(
        warehouse, [d["table"] for d in spec.datasets.values() if not is_ops(d)]
    )
    columns |= {d["table"]: ops_columns(d["table"]) for d in spec.datasets.values() if is_ops(d)}
    files: dict[str, dict[str, Any]] = {
        f"{BUNDLE_ROOT}/metadata.yaml": {
            "version": VERSION,
            "type": "assets",
            "timestamp": datetime.now(UTC).isoformat(),
        },
        f"{BUNDLE_ROOT}/databases/retail_gold.yaml": database_asset(database_uri),
    }
    for key, dataset in spec.datasets.items():
        files[f"{BUNDLE_ROOT}/datasets/retail_gold/{dataset['table']}.yaml"] = dataset_asset(
            key, spec, columns[dataset["table"]], ops_schema if is_ops(dataset) else schema
        )
    for key, chart in spec.charts.items():
        files[f"{BUNDLE_ROOT}/charts/{key}.yaml"] = chart_asset(key, chart, spec)
    for dashboard in spec.dashboards:
        files[f"{BUNDLE_ROOT}/dashboards/{dashboard['key']}.yaml"] = dashboard_asset(
            dashboard, spec
        )
    return files


def write_bundle(files: dict[str, dict[str, Any]], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for path, content in sorted(files.items()):
            archive.writestr(path, yaml.safe_dump(content, sort_keys=False, allow_unicode=True))
    out.write_bytes(buffer.getvalue())


# --- CLI ------------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m retail.bi", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    snap = commands.add_parser("snapshot", help="copy gold into a read-only BI file")
    snap.add_argument("--warehouse", type=Path, required=True)
    snap.add_argument("--out", type=Path, required=True)
    snap.add_argument("--lake", default=os.environ.get("RETAIL_LAKE_URL"),
                      help="folder lake to copy the monitoring tables from (file://)")  # fmt: skip

    bundle = commands.add_parser("bundle", help="build the Superset import bundle")
    bundle.add_argument("--bi-dir", type=Path, required=True)
    bundle.add_argument("--snapshot", type=Path, required=True, help="to read column types")
    bundle.add_argument("--database-uri", required=True, help="as Superset will open it")
    bundle.add_argument("--schema", default=SCHEMA, help="where the tables are in that database")
    bundle.add_argument("--ops-schema", default=OPS_SCHEMA, help="where the monitoring tables are")
    bundle.add_argument("--out", type=Path, required=True)

    args = parser.parse_args(argv)
    if args.command == "snapshot":
        counts = snapshot(args.warehouse, args.out, lake=args.lake)
        gold = [t for t in counts if not t.startswith(f"{OPS_SCHEMA}.")]
        print(f"Snapshot {args.out}: {len(gold)} gold tables, {len(counts) - len(gold)} monitoring")
        for table in ("bi_orders", "bi_sales_daily", "bi_funnel_daily", "bi_customers",
                      *(f"{OPS_SCHEMA}.{name}" for name in ("retail_executions",
                                                            "retail_test_results"))):  # fmt: skip
            if table in counts:
                print(f"  {table:<18} {counts[table]:>10,} rows")
    else:
        spec = load_spec(args.bi_dir)
        files = bundle_files(spec, args.snapshot, args.database_uri, args.schema, args.ops_schema)
        write_bundle(files, args.out)
        print(
            f"Bundle {args.out}: {len(spec.datasets)} datasets, {len(spec.measures)} measures, "
            f"{len(spec.charts)} charts, {len(spec.dashboards)} dashboards"
        )


if __name__ == "__main__":
    main()
