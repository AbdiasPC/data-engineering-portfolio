# dataplat: the shared platform code

The Python every domain of the portfolio runs on. It started inside scenario 01 (`retail`), and moved here when scenario 02 (payments) needed the same pieces: one data team, one platform, no domain importing another's internals.

| Module | What it does |
|---|---|
| `lake` | The lake as an object store: a local folder or S3 (`file://…`, `s3://bucket/prefix`). Each domain gets its own root (scenario 02 will use `s3://<lake>/payments`) |
| `state` | Watermarks and locks: a local folder or the DynamoDB table `etl_control` |
| `ops` | The data operations monitor: steps, executions and data quality checks, recorded per domain (`<project>_step_details`, `<project>_executions`, `<project>_test_results` in `data_ops`) |
| `catalog` | Registers partitioned lake folders as Glue tables, finished partitions only |
| `publish` | Copies a dbt warehouse's silver and gold to the lake as Parquet and registers them in Glue |
| `costs` | The daily AWS bill by service, and each domain's Athena workgroup, in `platform_costs` |
| `alerts` | The failed-run email and the heartbeat metric, per DAG |
| `awscreds` | AWS keys for DuckDB, and the store's password from Secrets Manager, at task start |
| `athena` | Runs SQL on Athena for checks |

## What stays in a domain

What only one domain knows: its sources and their extraction, its hops (which table each task reads and writes, `retail.ops`), its landing tables (`retail.catalog`), its quality checks against its truth ledger (`retail.quality`), and its dashboards. Retail's BI generator stays in `retail` until a second domain has dashboards (milestone M6 of [scenario 02](../../scenarios/02-payments-settlement/DESIGN.md)).

## The domain of a record

Monitoring records name their domain (`project`). It's `DATAPLAT_PROJECT` if set, otherwise the first word of the Airflow DAG's id (`retail_daily` is `retail`). Importing a domain's package sets it too, so a command typed by hand records under the right name.

## Tests

`platform/dataplat/tests`, run with the rest by `make test`. The monitor, catalog and publish are also tested through retail's tests, which use them end to end.
