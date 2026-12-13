# Orchestration: Airflow

Airflow 3 runs the retail pipeline on a schedule, on the AWS runtime VM ([`../runtime`](../runtime/)). Each DAG run is **one simulated day**, carried end to end:

```
replay_day ─▶ wait_for_lag ─┬─▶ extract_store ─▶ load_bronze ─┬─▶ build_warehouse ─▶ check_quality ─▶ publish_silver_gold
                            └─▶ compact_clickstream ──────────┘
                                                          (after all of them) ─▶ monitor
                                                                               ─▶ fail_if_a_task_failed
                                                                               ─▶ heartbeat
```

| Task | What it does |
|---|---|
| `replay_day` | Writes the next simulated day into the store database, and lands its web events in the lake's raw zone. When the replay window is over, the run is **skipped**, not failed. |
| `wait_for_lag` | Waits out the extraction's 30-second safety lag, so the day's last writes are in this run. |
| `extract_store` | Lands store changes since the last watermark in raw, as untouched JSON Lines. |
| `load_bronze` | Types each landed run into bronze Parquet. |
| `compact_clickstream` | Turns raw web events into bronze Parquet, in parallel with the store's branch. |
| `build_warehouse` | `dbt build`: silver and gold, with all their tests. A failed test fails the run. Each test's result is recorded in `retail_test_results`. |
| `check_quality` | Checks gold is fresh (each table reaches the last day the ledger has orders, sales or web sessions on) and reconciles with the truth ledger: orders, GMV and payments. Records each check in `retail_test_results` and fails, before anything is published, if an error-level one fails. |
| `publish_silver_gold` | Copies silver and gold to the lake as Parquet and, on S3, updates the Glue tables Athena reads. Runs only after every test and check has passed. |
| `monitor` | Runs after every other task, even when one failed: rolls the steps they recorded up into the run's rows in `retail_executions`, in the shared `data_ops` database (see the [scenario README](../../scenarios/01-retail-ecommerce/README.md#data-operations-monitor)), and fails if any table failed. |
| `fail_if_a_task_failed` | Runs only if a task failed: emails an alert (SNS topic `retail-alerts`) and fails the run. Airflow judges a run by its last tasks, so without it a task killed before it recorded anything could leave the run green. |
| `heartbeat` | Runs only if no task failed (skipped days count): adds 1 to the CloudWatch metric `Retail/SuccessfulRuns`. An alarm emails when it stays at zero for 3 hours, which is how a stuck scheduler or a stopped VM shows up. |

Every task can be retried safely: a replay day is applied once, all or nothing; clickstream files are rewritten byte for byte; the extraction commits its watermark only after its raw manifest; bronze loads each landed run once; dbt rebuilds from bronze; publishing overwrites each table's single file. Runs never overlap (`max_active_runs=1`), because days must be applied in order and DuckDB has a single writer.

A second DAG, **`platform_costs`**, runs once a day at 06:30 UTC: one task, `collect_costs`, writes the last three days of the AWS bill (Cost Explorer, by service) and of Athena's queries to `retail_costs` in `data_ops`. Off AWS it has nothing to collect and succeeds.

## Run it

The DAG runs in the [runtime](../runtime/): Docker Compose on the AWS VM, every hour, with the S3 lake, the DynamoDB watermarks, the Glue catalogs and the store on RDS. The same stack runs in CI and on a laptop with a folder lake; see the runtime README for both.

```bash
make vm-airflow-ui                               # Airflow on the VM, at http://localhost:8080
make vm-logins                                   # its admin password
make vm-run CMD='make airflow-trigger airflow-wait'  # run the next simulated day now
```

After changing the DAG or the pipeline, merge to `main` and run `make vm-deploy`: it rebuilds the image on the VM and restarts Airflow with it.

### Credentials on AWS

- **AWS:** containers use the VM role's credentials from the instance metadata service, rotated by AWS. boto3 steps (extract, compact, publish, monitor) read them directly. `dbt` reads S3 through DuckDB, which only takes keys, so that task first loads the current ones into its own environment (`python -m dataplat.awscreds`). They're never written to a log.
- **Alerts:** `dataplat.alerts` publishes to the topic and the metric with the same role. Their names come from `RETAIL_ALERTS_TOPIC_ARN` and `RETAIL_METRICS_NAMESPACE` (written by `write-env.sh`); left empty, as in CI and on a laptop, the tasks print that nothing was sent and succeed.
- **The store:** RDS keeps the password in Secrets Manager and rotates it. `replay_day` and `extract_store` read the current one when they start (`python -m dataplat.awscreds database-url`) into their own environment. A failed read fails the task.

## How it fits together

- **Image** (`Dockerfile`): the official Airflow image plus the pipeline code, the dbt project and the DAGs. The pipeline has its own virtualenv (`/opt/pipeline`), separate from Airflow's, so dbt, Polars and Airflow never have to agree on dependency versions. It's built where it runs; no registry.
- **Data**: the repository's `data/` folder is mounted at `/opt/retail/data`: the Olist files and ledger the replay reads, the dbt warehouse, and task logs.
- **Executor**: `LocalExecutor`: tasks run inside the scheduler container, so there are no Celery workers and no Redis. Airflow's own metadata is a separate Postgres in the same Compose project.

## Checks

- `make test-dags` checks the DAGs in their own virtualenv: task order, the quality gate before publishing, the costs DAG's schedule, the skip on a finished replay, the wait covering the extraction lag, no database password in any command, the store password read at task start on AWS, and that `compose.yaml` sets what the DAG reads and listens on 127.0.0.1 only.
- CI runs the whole runtime on GitHub's runners (`.github/workflows/runtime.yml`) with the same `make` targets: one simulated day on test data, then checks on the warehouse and the monitoring.

## Troubleshooting

| Symptom | Fix |
|---|---|
| A run fails (alert email "retail_daily: run failed") | Open it in the UI (`make vm-airflow-ui`) and read the failed task's log; `retail_executions` in `data_ops` has the per-table outcome. Every task is safe to clear and re-run. |
| Alert email "ALARM: retail-pipeline-quiet" | No run has succeeded for 3 hours. `make project-status`, then `make vm-run CMD='make runtime-ps'` and the runs in the UI. It clears by itself after the next good run. |
| `replay_day` or `extract_store` can't connect to the store | On AWS: check the database is running (`make project-status`). Locally: the `retail-db` container must be running (`make db-up`); `make runtime-up` connects it to the stack's network. |
| `make transform` fails with a lock error (laptop) | The warehouse file is open in Airflow's `build_warehouse` task or in DBeaver. Wait for the run to finish, or disconnect DBeaver. |
