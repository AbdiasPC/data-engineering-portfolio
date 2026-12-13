"""Retail's hops for the data operations monitor (the monitor itself: ``dataplat.ops``).

The steps retail's tasks record, written as layer.schema.table::

    task          from                              to
    extract       source.shop.<table>               raw.retail_lake.raw_<table>
    load_bronze   raw.retail_lake.raw_<table>       bronze.retail_lake.bronze_<table>
    compact       raw.retail_lake.raw_clickstream   bronze.retail_lake.bronze_clickstream
    dbt           bronze / silver models            silver.silver.<model>, gold.gold.<model>
    publish       silver.silver.<t>, gold.gold.<t>  silver/gold.retail_lake.<t>

dbt models read bronze through the ``bronze_rds`` and ``bronze_clickstream``
macros, which dbt's manifest doesn't see as dependencies, so the inputs come
from the SQL (``lake_inputs``). The command line is the monitor's, with them::

    python -m retail.ops record-dbt --lake … --run-results … --manifest … --exit-code 0
    python -m retail.ops summarize --lake … [--ops-database data_ops]
"""

import re

from dataplat import ops
from dataplat.ops import (
    WILDCARD,
    Check,
    Context,
    Recorder,
    Ref,
    Step,
    lake_ref,
    nothing_new,
    publish_step,
    publish_target,
    tag,
    write_checks,
)

__all__ = [
    "WILDCARD", "Check", "Context", "Recorder", "Ref", "Step", "clickstream_hop", "compact_step",
    "extract_step", "extract_target", "lake_inputs", "lake_ref", "load_step", "load_target",
    "nothing_new", "publish_step", "publish_target", "tag", "write_checks",
]  # fmt: skip


def extract_target(table: str) -> tuple[Ref, list[Ref]]:
    return lake_ref("raw", f"raw_{table}"), [("source", "shop", table)]


def load_target(table: str) -> tuple[Ref, list[Ref]]:
    return lake_ref("bronze", f"bronze_{table}"), [lake_ref("raw", f"raw_{table}")]


def clickstream_hop() -> tuple[Ref, list[Ref]]:
    return lake_ref("bronze", "bronze_clickstream"), [lake_ref("raw", "raw_clickstream")]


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
    target, inputs = clickstream_hop()
    return Step("compact", target, inputs, "success", result.started_at, result.ended_at,
                rows_in=result.rows + result.rejected, rows_out=result.rows,
                rows_rejected=result.rejected, partition=f"dt={result.dt}")  # fmt: skip


_BRONZE_RDS = re.compile(r"bronze_rds\(\s*['\"](\w+)['\"]\s*\)")


def lake_inputs(raw_sql: str) -> list[Ref]:
    """The bronze tables a model's SQL reads through retail's macros."""
    inputs = [lake_ref("bronze", f"bronze_{t}") for t in _BRONZE_RDS.findall(raw_sql)]
    if "bronze_clickstream(" in raw_sql:
        inputs.append(lake_ref("bronze", "bronze_clickstream"))
    return inputs


def main(argv: list[str] | None = None) -> None:
    ops.main(argv, lake_inputs=lake_inputs)


if __name__ == "__main__":
    main()
