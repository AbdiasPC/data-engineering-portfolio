# Orchestration: Airflow on a local kind cluster

Airflow 3 runs the retail pipeline on a schedule, inside a Kubernetes cluster on your laptop. Each DAG run is **one simulated day**, carried end to end:

```
replay_day ─▶ wait_for_lag ─┬─▶ extract_store ─▶ load_bronze ─┬─▶ build_warehouse ─▶ publish_silver_gold
                            └─▶ compact_clickstream ──────────┘
                                                          (after all of them) ─▶ monitor
                                                                               ─▶ fail_if_a_task_failed
```

| Task | What it does |
|---|---|
| `replay_day` | Writes the next simulated day into the store database, and lands its web events in the lake's raw zone. When the replay window is over, the run is **skipped**, not failed. |
| `wait_for_lag` | Waits out the extraction's 30-second safety lag, so the day's last writes are in this run. |
| `extract_store` | Lands store changes since the last watermark in raw, as untouched JSON Lines. |
| `load_bronze` | Types each landed run into bronze Parquet. |
| `compact_clickstream` | Turns raw web events into bronze Parquet, in parallel with the store's branch. |
| `build_warehouse` | `dbt build`: silver and gold, with all their tests. A failed test fails the run. |
| `publish_silver_gold` | Copies silver and gold to the lake as Parquet and, on S3, updates the Glue tables Athena reads. Runs only after every test has passed. |
| `monitor` | Runs after every other task, even when one failed: rolls the steps they recorded up into the run's rows in `retail_executions`, in the shared `data_ops` database (see the [scenario README](../../scenarios/01-retail-ecommerce/README.md#data-operations-monitor)), and fails if any table failed. |
| `fail_if_a_task_failed` | Runs only if a task failed, and fails the run. Airflow judges a run by its last tasks, so without it a task killed before it recorded anything could leave the run green. |

Every task can be retried safely: a replay day is applied once, all or nothing; clickstream files are rewritten byte for byte; the extraction commits its watermark only after its raw manifest; bronze loads each landed run once; dbt rebuilds from bronze; publishing overwrites each table's single file. Runs never overlap (`max_active_runs=1`), because days must be applied in order and DuckDB has a single writer.

## Run it

You only need Docker Desktop, running. `make setup` also downloads kind, kubectl and Helm into the repository's `.tools/bin` folder: pinned versions, each checked against its project's published checksum, and nothing installed system-wide. (`make tools` does just that step, and `make cluster-up` runs it if needed.) The Makefile calls those copies by their full path, so whatever versions you have elsewhere don't matter. To use them in your own terminal: `export PATH="$PWD/.tools/bin:$PATH"`.

Start from a store with data, as for the `make` pipeline (`make db-up`, then `make backfill`). Then:

```bash
make cluster-up       # kind cluster "data-platform", sharing data/ with it
make airflow-up       # build the image, load it into the cluster, install Airflow (first time: ~5-10 min)
make airflow-trigger  # run the next simulated day now
make airflow-ui       # http://localhost:8080, login admin / admin (Ctrl+C to stop)
```

Once unpaused, the DAG also runs on its own every hour (`RETAIL_SCHEDULE` in `values.yaml`): one simulated day per real hour. After changing code, run `make airflow-up` again: it builds a new image tag, so the pods restart with the new code.

To stop: `make airflow-down` removes Airflow, `make cluster-down` removes the cluster. Your `data/` folder is kept either way.

### On the AWS lake

The same DAG can write to the real lake on AWS (the bucket, table and catalog from `make aws-apply`), on its hourly schedule:

```bash
make aws-login              # your own session, used to look up the account
make airflow-aws-login      # Airflow's session: browser sign-in, pick the project
make airflow-up ON_AWS=1    # redeploy with the S3 lake, the DynamoDB state and the Glue catalog
make airflow-trigger        # run the next simulated day now
```

- **Airflow's own session.** Airflow signs in with its own `aws login` session, stored in `data/aws/` (git-ignored). The cluster already shares that folder. Your `~/.aws` never enters the cluster, and there are no access keys.
- **How tasks use it.** boto3 steps (extract, compact, publish) read the session directly and refresh it as needed. `dbt` reads S3 through DuckDB, which only takes keys, so that task first loads the session's short-lived keys into its own environment (`python -m retail.awscreds`). They are never written to a log.
- **The source stays local.** The store database is still the local Postgres, and the warehouse file is local. Only the lake, the watermarks and the catalog are on AWS, so the dashboards on Athena (`make bi-up ON_AWS=1`) show each new day after the run's `publish_silver_gold`.
- **The session lasts up to 12 hours.** After that, runs fail with an expired-token error. Run `make airflow-aws-login` again: no redeploy is needed, and failed runs can be cleared and re-run from the UI.
- **Back to the local lake:** run `make airflow-up`, without `ON_AWS`.

## How it fits together

- **Image** (`Dockerfile`): the official Airflow image plus the pipeline code, the dbt project and the DAGs. The pipeline has its own virtualenv (`/opt/pipeline`), separate from Airflow's, so dbt, Polars and Airflow never have to agree on dependency versions. The image is loaded straight into the cluster; no registry.
- **Data**: kind mounts the repository's `data/` folder into the cluster node (`kind-cluster.yaml`), and the Airflow pods mount it at `/opt/retail/data`. The pipeline in the cluster and the `make` targets on your machine read and write the same files.
- **Store database**: the Postgres container from `make db-up` joins the cluster's Docker network as `retail-db`, so pods reach it by name. Airflow's own metadata lives in a separate Postgres that the chart installs.
- **Chart**: the official Apache Airflow Helm chart, version pinned in the Makefile, with `LocalExecutor`: tasks run inside the scheduler pod, so there are no Celery workers and no Redis to run.

## Checks

- `make test-dags` checks the DAG in its own virtualenv: task order, the skip on a finished replay, the wait covering the extraction lag, no database password in any command, and that the deployment files set what the DAG reads.
- CI runs the whole thing on GitHub's runners (`.github/workflows/airflow-kind.yml`): it downloads the tools and creates the cluster with these same `make` targets, runs one simulated day on test data and checks the warehouse.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `make tools` fails with a checksum mismatch | The download was corrupted or blocked by a network filter. Run `make tools` again; it never keeps a file that fails the check. |
| `make airflow-up` times out | Check `kubectl get pods -n airflow`. Pods in `ErrImageNeverPull` mean the image wasn't loaded: run `make airflow-up` again. Give Docker Desktop at least 6 GB of memory. |
| `replay_day` or `extract_store` can't connect to the database | The store container must be running and named `retail-db` (`make db-up`). `make airflow-up` connects it to the cluster's network. If you recreated it, run `make airflow-up` again. |
| `Permission denied` under `/opt/retail/data` | Airflow runs as user 50000 in the pods. Give it write access to `data/`: `chmod -R a+rwX data`. |
| Port 8080 already in use | Stop what's using it, or run `kubectl port-forward svc/airflow-api-server 8081:8080 -n airflow`. |
| `make transform` fails with a lock error | The warehouse file is open in Airflow's `build_warehouse` task or in DBeaver. Wait for the run to finish, or disconnect DBeaver. |
