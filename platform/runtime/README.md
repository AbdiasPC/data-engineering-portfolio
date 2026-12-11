# The runtime: Airflow and Superset on one VM

Everything that runs the retail project lives on AWS. Nothing runs on a laptop:

```
                        AWS account (us-east-2)
 ┌──────────────────────────────────────────────────────────────────────┐
 │  VM retail-runtime (EC2, no inbound port)                            │
 │   Docker Compose (compose.yaml)                                      │
 │   ├─ Airflow: api-server, scheduler (runs the tasks), dag-processor  │
 │   │           + its own metadata Postgres                            │
 │   └─ Superset ───────────── Athena ──┐                               │
 │        │ tasks                        │                              │
 │        ├──────────▶ RDS PostgreSQL (the store; password in           │
 │        │            Secrets Manager, rotated by RDS)                 │
 │        └──────────▶ S3 lake · DynamoDB watermarks · Glue catalogs ◀──┘
 └──────────────────────────────────────────────────────────────────────┘
        ▲
        │ Systems Manager: make vm-shell / vm-airflow-ui / vm-superset
      you
```

- **The lake is the record.** Raw, bronze, silver and gold live in S3, the watermarks in DynamoDB, the tables in Glue. The VM's disk only holds what can be rebuilt or re-downloaded: the dbt warehouse (rebuilt from bronze on every run), Airflow's metadata, Superset's settings, and the Olist files and ledger the replay reads.
- **No keys anywhere.** Containers get the VM role's credentials from the instance metadata service, rotated by AWS. The store's password is read from Secrets Manager by each task when it starts, so RDS can rotate it.
- **No open port.** Both UIs listen on the VM's 127.0.0.1 only. You reach them through Systems Manager port forwarding, signed in with your own AWS login.

The VM, the database, their security groups and the VM's role are Terraform (`platform/terraform`, module `retail_runtime`).

## Day to day, from your machine

Sign in first with `make aws-login` (and `make tools` once, for the Session Manager plugin).

| Command | What it does |
|---|---|
| `make vm-airflow-ui` | Airflow at http://localhost:8080 until Ctrl+C. |
| `make vm-superset` | Superset at http://localhost:8088 until Ctrl+C. |
| `make vm-logins` | The admin passwords for both (generated on the VM, kept in its `data/runtime`). |
| `make vm-deploy` | Checks out `main` on the VM (or `VM_REF=<branch>`) and rebuilds and restarts Airflow and Superset. |
| `make vm-run CMD='…'` | Runs any command in the repository on the VM, e.g. `CMD='make runtime-ps'` or `CMD='make airflow-trigger airflow-wait'`. |
| `make vm-shell` | A shell on the VM (as `ssm-user`; the repository is in `/srv/portfolio`). |
| `make project-status` / `project-pause` / `project-resume` | See, stop or start the VM and the database. Everything restarts by itself on resume. Pausing silences the alarm below; resuming turns it back on. |
| `make alerts-subscribe EMAIL=…` | Sends the alerts to an address, after you click the confirmation link AWS emails. The address isn't stored in the repository. |
| `make alerts-unsubscribe EMAIL=…` | Stops sending the alerts to an address. |
| `make alerts-status` | The alarm's state and the confirmed addresses. |
| `make vm-replay-restart` | Starts the replay over from day 1, after you type "yes". See below. |

You get an email when a run fails (from its `fail_if_a_task_failed` task), and when no run has succeeded for 3 hours (CloudWatch alarm `retail-pipeline-quiet`, fed by each good run's `heartbeat` task), which covers a stuck scheduler, Airflow down or the VM stopped. The alarm emails again when runs are back.

The DAG runs every hour. Each run moves the simulation one day forward; once the replay window is over, runs are skipped (see [the DAG](../airflow/)).

### Starting the replay over

A finished replay leaves the dashboards frozen on its last day. `make vm-replay-restart` starts a new 90-day window ending this week, rebuilt from nothing rather than patched, so what the dashboards show always comes from one run of the pipeline:

1. pauses the DAG and waits for a running run to finish;
2. deletes the lake in S3 except `ops/` (the run history in `data_ops` stays), every table's watermark in `etl_control`, the Glue tables of `retail_lake` (old dates' partitions would point at nothing; publishing creates them again), and the VM's warehouse and replay ledger;
3. drops the store's `shop` schema on RDS and loads Olist's history again (`retail.backfill`);
4. unpauses the DAG. The next hourly run is day 1, and gold is back in the dashboards after it.

It checks for the Olist files and the store's address before deleting anything, and running it again is safe. The S3 bucket keeps deleted objects' old versions for 30 days. The same thing on a laptop or in CI is `make runtime-replay-restart CONFIRM=yes`.

## The stack

`compose.yaml` is one Docker Compose project, `retail`, built from this repository:

| Service | What it is |
|---|---|
| `airflow-db` | Postgres 16 for Airflow's metadata, in a Docker volume. The run history of record is `retail_executions` in the `data_ops` catalog, so this can be rebuilt. |
| `airflow-init` | Migrates that database and creates the admin user, then exits. |
| `airflow-apiserver` | The UI and API, on 127.0.0.1:8080. |
| `airflow-scheduler` | Schedules and runs the tasks (`LocalExecutor`: no workers, no Redis). |
| `airflow-dag-processor` | Parses the DAG. |
| `superset` | The dashboards, on 127.0.0.1:8088, querying gold through Athena. |

All of them restart with Docker, so the stack comes back after `make project-resume` or a reboot. The Airflow image is the official one plus the pipeline, the dbt project and the DAG ([`../airflow/Dockerfile`](../airflow/Dockerfile)); the Superset image adds the Athena and DuckDB drivers ([`../superset/Dockerfile`](../superset/Dockerfile)). Both are built on the VM.

`make runtime-up` writes `data/runtime/runtime.env` (with `write-env.sh`) and starts Airflow; `make runtime-bi` generates the dashboards from [`bi/`](../../scenarios/01-retail-ecommerce/bi/) and starts Superset. Secrets are generated once into `data/runtime/secrets.env`, readable only by its owner.

## The same stack in CI, or on a laptop

`RUNTIME_MODE=local` (the default) runs the identical stack on a folder lake under `data/`, with the store in the `retail-db` container:

```bash
make db-up && make backfill                # a store with data
make runtime-up                            # Airflow on http://localhost:8080
make airflow-trigger airflow-wait          # one simulated day, end to end
make runtime-bi                            # Superset on http://localhost:8088
make runtime-logins                        # the passwords
make runtime-down                          # stop (data/ is kept)
```

That's what CI does on every pull request (`.github/workflows/runtime.yml`): one simulated day through Airflow, checks on the warehouse and the monitoring, then every chart through Superset and every dashboard in a browser.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `make vm-…` says there's no VM | Sign in (`make aws-login`); check `make project-status`. |
| `SessionManagerPlugin is not found` | Run `make tools`. |
| A task fails with an access error | The VM role allows only what the pipeline does (`platform/terraform/envs/aws-bootstrap/runtime_role.tf`); a new kind of call needs a line there and `make aws-bootstrap`. |
| Superset says there's no warehouse yet | The first run hasn't built it. `make vm-run CMD='make airflow-task TASK=build_warehouse'`, then `make vm-deploy`. |
| Port 8080 or 8088 already in use locally | Something else holds it; stop it, or forward another port with `aws ssm start-session … localPortNumber=…`. |
