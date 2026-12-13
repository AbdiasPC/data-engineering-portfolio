"""Publish retail's silver and gold to the lake (``dataplat.publish``).

On S3 it also registers retail's raw and bronze tables (``retail.catalog``)::

    python -m retail.publish --warehouse data/warehouse/retail.duckdb \\
        --lake s3://retail-lake-<account>-<region> --catalog-database retail_lake
"""

from dataplat import publish
from retail.catalog import landing_tables


def main(argv: list[str] | None = None) -> None:
    publish.main(argv, landing=landing_tables)


if __name__ == "__main__":
    main()
