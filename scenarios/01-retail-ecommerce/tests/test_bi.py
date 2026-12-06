"""The dashboard spec: measures and dashboards must resolve before they reach a BI tool.

These run without a warehouse. The checks against real gold numbers live in
test_silver.py, which builds one end to end.
"""

from pathlib import Path

import pytest

from retail.bi import Spec, SpecError, chart_params, load_spec, stable_uuid, validate

BI_DIR = Path(__file__).resolve().parents[1] / "bi"


@pytest.fixture(scope="module")
def spec() -> Spec:
    return load_spec(BI_DIR)


def test_the_shipped_spec_is_valid(spec):
    assert len(spec.dashboards) == 5
    assert {d["key"] for d in spec.dashboards} == {
        "sales", "delivery", "vouchers", "funnel", "customers",
    }  # fmt: skip


def test_every_measure_has_both_tools_and_a_definition(spec):
    for name, measure in spec.measures.items():
        assert measure["superset"] and measure["quicksight"], name
        assert len(measure["definition"]) > 15, name


def test_ratios_are_ratios_of_sums_in_both_tools(spec):
    """An average of row-level ratios gives wrong totals; every rate divides sums."""
    for name, measure in spec.measures.items():
        if "/" in measure["superset"]:
            assert measure["superset"].count("SUM(") >= 2, name
            assert measure["quicksight"].count("sum(") >= 2, name


def edited(spec: Spec, **changes) -> Spec:
    return Spec(
        datasets=spec.datasets,
        measures=changes.get("measures", spec.measures),
        charts=changes.get("charts", spec.charts),
        dashboards=changes.get("dashboards", spec.dashboards),
    )


def test_a_typo_in_a_measure_name_is_caught(spec):
    charts = dict(spec.charts)
    charts["sales_gmv"] = {**charts["sales_gmv"], "metric": "gvm"}
    with pytest.raises(SpecError, match="unknown measure gvm"):
        validate(edited(spec, charts=charts))


def test_a_measure_from_another_dataset_is_caught(spec):
    """A chart reads one table: it can't use a measure defined on another one."""
    charts = dict(spec.charts)
    charts["sales_gmv"] = {**charts["sales_gmv"], "metric": "orders"}
    with pytest.raises(SpecError, match="belongs to orders"):
        validate(edited(spec, charts=charts))


def test_a_chart_left_off_every_dashboard_is_caught(spec):
    charts = {**spec.charts, "orphan": {**spec.charts["sales_gmv"], "title": "Orphan"}}
    with pytest.raises(SpecError, match="orphan isn't on any dashboard"):
        validate(edited(spec, charts=charts))


def test_uuids_are_stable_so_imports_update_instead_of_duplicating():
    assert stable_uuid("chart", "sales_gmv") == stable_uuid("chart", "sales_gmv")
    assert stable_uuid("chart", "sales_gmv") != stable_uuid("dashboard", "sales_gmv")


def test_horizontal_bars_put_the_first_item_on_top(spec):
    by_name = chart_params("voucher_by_experience", spec.charts["voucher_by_experience"], spec)
    assert by_name["orientation"] == "horizontal"
    assert by_name["x_axis_sort"] == "previous_experience" and by_name["x_axis_sort_asc"] is False
    by_value = chart_params("sales_by_category", spec.charts["sales_by_category"], spec)
    assert by_value["x_axis_sort"] == "gmv" and by_value["x_axis_sort_asc"] is True
    vertical = chart_params("sales_by_region", spec.charts["sales_by_region"], spec)
    assert vertical["orientation"] == "vertical" and vertical["x_axis_sort_asc"] is False


def test_every_chart_reacts_to_the_dashboard_date_filter(spec):
    for key, chart in spec.charts.items():
        params = chart_params(key, chart, spec)
        temporal = [f for f in params["adhoc_filters"] if f.get("operator") == "TEMPORAL_RANGE"]
        assert temporal == [
            {
                "clause": "WHERE",
                "comparator": "No filter",
                "expressionType": "SIMPLE",
                "operator": "TEMPORAL_RANGE",
                "subject": spec.datasets[chart["dataset"]]["time_column"],
            }
        ], key
