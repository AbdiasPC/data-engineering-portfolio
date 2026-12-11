"""Run every imported retail chart through Superset's own query engine.

For each chart on the retail dashboards, build the query the chart asks for
(its metrics, its grouping, its filters) and run it the way the chart would,
through Superset's semantic layer and the DuckDB driver. Fails if any chart
errors or returns no rows, and prints the KPI values so they can be compared
with gold. Runs inside the Superset container (make bi-check).

--allow-empty accepts charts that return no rows (only errors fail): for small
test data, where some charts legitimately have nothing to show.
"""

import sys
from typing import Any

from superset.app import create_app

app = create_app()


def axis_column(name: str, grain: str | None = None) -> dict[str, Any]:
    column: dict[str, Any] = {
        "columnType": "BASE_AXIS",
        "expressionType": "SQL",
        "label": name,
        "sqlExpression": name,
    }
    if grain:
        column["timeGrain"] = grain
    return column


def query_for(params: dict[str, Any]) -> dict[str, Any]:
    """The query a chart's settings ask for (what the chart's frontend builds)."""
    viz = params["viz_type"]
    sql = [f for f in params.get("adhoc_filters", []) if f.get("sqlExpression")]
    extras = {
        key: " AND ".join(f"({f['sqlExpression']})" for f in sql if f["clause"] == clause)
        for key, clause in (("where", "WHERE"), ("having", "HAVING"))
    }
    query: dict[str, Any] = {
        "time_range": "No filter",
        "extras": {key: value for key, value in extras.items() if value},
        "row_limit": params.get("row_limit") or 10000,
    }
    if viz == "big_number_total":
        query |= {"metrics": [params["metric"]], "columns": []}
    elif viz == "echarts_timeseries_line":
        query |= {
            "metrics": params["metrics"],
            "columns": [
                axis_column(params["x_axis"], params["time_grain_sqla"]),
                *params.get("groupby", []),
            ],
        }
    elif viz == "echarts_timeseries_bar":
        query |= {
            "metrics": params["metrics"],
            "columns": [axis_column(params["x_axis"]), *params.get("groupby", [])],
        }
        if params.get("x_axis_sort"):
            query["orderby"] = [[params["x_axis_sort"], params.get("x_axis_sort_asc", False)]]
    elif viz == "table":
        query |= {"metrics": params["metrics"], "columns": params["groupby"]}
        if params.get("timeseries_limit_metric"):
            query["orderby"] = [[params["timeseries_limit_metric"], not params["order_desc"]]]
    else:
        raise ValueError(f"unexpected chart type {viz}")
    return query


def main(allow_empty: bool = False) -> int:
    from superset.commands.chart.data.get_data_command import ChartDataCommand
    from superset.common.query_context_factory import QueryContextFactory
    from superset.extensions import db
    from superset.models.dashboard import Dashboard

    failures = 0
    dashboards = (
        db.session.query(Dashboard).filter(Dashboard.slug.like("retail-%")).order_by("id").all()
    )
    if not dashboards:
        print("No retail dashboards found: run make runtime-bi first.")
        return 1
    for dashboard in dashboards:
        print(f"\n{dashboard.dashboard_title}")
        for chart in dashboard.slices:
            params = chart.form_data
            try:
                context = QueryContextFactory().create(
                    datasource={"id": chart.datasource_id, "type": "table"},
                    queries=[query_for(params)],
                    form_data=params,
                    result_type="full",
                    result_format="json",
                )
                result = ChartDataCommand(context).run()["queries"][0]
                rows = result.get("data") or []
                if result.get("error") or (not rows and not allow_empty):
                    raise RuntimeError(result.get("error") or "no rows")
                detail = f"{len(rows)} rows"
                if params["viz_type"] == "big_number_total" and rows:
                    detail = f"{params['metric']} = {rows[0][params['metric']]}"
                print(f"  ok    {chart.slice_name:<52} {detail}")
            except Exception as error:
                failures += 1
                print(f"  FAIL  {chart.slice_name:<52} {error}")
    print(f"\n{'All charts returned data.' if not failures else f'{failures} chart(s) failed.'}")
    return 1 if failures else 0


if __name__ == "__main__":
    from superset.extensions import security_manager
    from superset.utils.core import override_user

    # Queries run as a user (permissions, row-level security): the admin from make runtime-bi
    with app.test_request_context(), override_user(security_manager.find_user("admin")):
        sys.exit(main(allow_empty="--allow-empty" in sys.argv))
